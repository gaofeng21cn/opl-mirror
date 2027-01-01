package cache

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"opl-mirror/internal/config"
	"opl-mirror/internal/providers"
	"opl-mirror/internal/telemetry"
)

type indexedCacheEntry struct {
	meta        providers.EntryMeta
	dataModTime time.Time
	metaModTime time.Time
	metaSize    int64
}

type DiskItem struct {
	Path    string
	RelKey  string
	Product string
	Tier    string
	Size    int64
	ModTime time.Time
	Expired bool
}

func (s *Store) lookupIndexEntry(dataPath string) (indexedCacheEntry, bool) {
	s.indexMu.RLock()
	entry, ok := s.index[dataPath]
	s.indexMu.RUnlock()
	return entry, ok
}

func (s *Store) upsertIndexEntry(dataPath string, meta providers.EntryMeta, dataModTime, metaModTime time.Time, metaSize int64) {
	s.indexMu.Lock()
	if s.index == nil {
		s.index = make(map[string]indexedCacheEntry)
	}
	s.index[dataPath] = indexedCacheEntry{
		meta:        meta,
		dataModTime: dataModTime,
		metaModTime: metaModTime,
		metaSize:    metaSize,
	}
	s.indexMu.Unlock()
}

func (s *Store) UpsertIndexForDataPath(dataPath string, meta providers.EntryMeta, dataModTime time.Time) {
	metaMod := dataModTime
	var metaSz int64
	if minfo, err := os.Stat(dataPath + ".meta.json"); err == nil {
		metaMod = minfo.ModTime()
		metaSz = minfo.Size()
	}
	if dinfo, err := os.Stat(dataPath); err == nil {
		dataModTime = dinfo.ModTime()
	}
	s.upsertIndexEntry(dataPath, meta, dataModTime, metaMod, metaSz)
}

func (s *Store) DeleteIndexForDataPath(dataPath string) {
	s.indexMu.Lock()
	delete(s.index, dataPath)
	s.indexMu.Unlock()
}

func evaluateCacheMetaFreshness(meta providers.EntryMeta) (fresh, stale bool) {
	age := time.Since(time.Unix(meta.CachedAt, 0))
	if meta.Immutable {
		if meta.TTLSeconds > 0 && age > time.Duration(meta.TTLSeconds)*time.Second {
			return false, true
		}
		return true, true
	}
	if age <= time.Duration(meta.TTLSeconds)*time.Second {
		return true, true
	}
	if age <= StaleGracePeriod {
		return false, true
	}
	return false, false
}

func isCacheMetaExpired(meta providers.EntryMeta, now time.Time) bool {
	if meta.TTLSeconds <= 0 {
		return false
	}
	age := now.Sub(time.Unix(meta.CachedAt, 0))
	if meta.Immutable {
		return age > time.Duration(meta.TTLSeconds)*time.Second
	}
	return age > time.Duration(meta.TTLSeconds)*time.Second+StaleGracePeriod
}

func (s *Store) sweepOrphanTempFiles() {
	s.cleanupMu.Lock()
	defer s.cleanupMu.Unlock()
	_ = filepath.WalkDir(s.cacheDir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		name := d.Name()
		if strings.HasPrefix(name, ".tmp-") || strings.HasPrefix(name, ".meta-") || strings.Contains(name, ".meta.json.tmp") {
			_ = os.Remove(p)
		}
		return nil
	})
}

func (s *Store) RemoveCacheItem(item DiskItem) {
	unlock := s.lockPathWrite(item.Path)
	s.DeleteIndexForDataPath(item.Path)
	_ = os.Remove(item.Path)
	_ = os.Remove(item.Path + ".meta.json")
	unlock()
	dir := filepath.Dir(item.Path)
	for dir != s.cacheDir && strings.HasPrefix(dir, s.cacheDir+string(filepath.Separator)) {
		if err := os.Remove(dir); err != nil {
			break
		}
		dir = filepath.Dir(dir)
	}
}

func evictLRU(items []DiskItem, total, limit int64, removeFn func(DiskItem)) ([]DiskItem, int64) {
	if total <= limit || limit <= 0 {
		return items, total
	}
	target := limit * 85 / 100
	sort.Slice(items, func(i, j int) bool {
		return items[i].ModTime.Before(items[j].ModTime)
	})
	kept := items[:0]
	for _, item := range items {
		if total > target {
			removeFn(item)
			total -= item.Size
			continue
		}
		kept = append(kept, item)
	}
	return kept, total
}

func (s *Store) evictAndPublishStatsLocked(rt *config.CompiledConfig, allItems []DiskItem, dirs []string) {
	var hotItems []DiskItem
	var heavyItems []DiskItem
	var hotTotal, heavyTotal int64

	if s.opts.KeepVersions > 0 {
		allItems, _ = PruneSupersededVersions(rt, allItems, s.opts.KeepVersions, s.RemoveCacheItem)
	}
	for _, item := range allItems {
		if item.Tier == "heavy" {
			heavyItems = append(heavyItems, item)
			heavyTotal += item.Size
		} else {
			hotItems = append(hotItems, item)
			hotTotal += item.Size
		}
	}

	useTiered := s.opts.HotMaxBytes > 0 || s.opts.HeavyMaxBytes > 0
	if useTiered {
		if s.opts.HotMaxBytes > 0 {
			hotItems, hotTotal = evictLRU(hotItems, hotTotal, s.opts.HotMaxBytes, s.RemoveCacheItem)
		}
		if s.opts.HeavyMaxBytes > 0 {
			heavyItems, heavyTotal = evictLRU(heavyItems, heavyTotal, s.opts.HeavyMaxBytes, s.RemoveCacheItem)
		}
	} else if s.opts.TotalMaxBytes > 0 {
		combined := append(hotItems, heavyItems...)
		combinedTotal := hotTotal + heavyTotal
		kept, _ := evictLRU(combined, combinedTotal, s.opts.TotalMaxBytes, s.RemoveCacheItem)
		hotItems, heavyItems = hotItems[:0], heavyItems[:0]
		hotTotal, heavyTotal = 0, 0
		for _, item := range kept {
			if item.Tier == "heavy" {
				heavyItems = append(heavyItems, item)
				heavyTotal += item.Size
			} else {
				hotItems = append(hotItems, item)
				hotTotal += item.Size
			}
		}
	}

	avail, availErr := s.freeBytesFn(s.cacheDir)
	if availErr == nil && s.opts.MinFreeBytes > 0 && avail < s.opts.MinFreeBytes {
		deficit := (s.opts.MinFreeBytes + LowDiskEvictHysteresis) - avail
		sort.Slice(heavyItems, func(i, j int) bool {
			return heavyItems[i].ModTime.Before(heavyItems[j].ModTime)
		})
		keptHeavy := heavyItems[:0]
		for _, item := range heavyItems {
			if deficit > 0 {
				s.RemoveCacheItem(item)
				heavyTotal -= item.Size
				deficit -= item.Size
				avail += item.Size
				continue
			}
			keptHeavy = append(keptHeavy, item)
		}
		heavyItems = keptHeavy
		if deficit > 0 {
			sort.Slice(hotItems, func(i, j int) bool {
				return hotItems[i].ModTime.Before(hotItems[j].ModTime)
			})
			keptHot := hotItems[:0]
			for _, item := range hotItems {
				if deficit > 0 {
					s.RemoveCacheItem(item)
					hotTotal -= item.Size
					deficit -= item.Size
					avail += item.Size
					continue
				}
				keptHot = append(keptHot, item)
			}
			hotItems = keptHot
		}
	}

	for i := len(dirs) - 1; i >= 0; i-- {
		_ = os.Remove(dirs[i])
	}

	byProd := make(map[string]telemetry.ProductDiskStats)
	for _, item := range hotItems {
		ds := byProd[item.Product]
		ds.CachedFiles++
		ds.CacheBytes += item.Size
		ds.HotBytes += item.Size
		byProd[item.Product] = ds
	}
	for _, item := range heavyItems {
		ds := byProd[item.Product]
		ds.CachedFiles++
		ds.CacheBytes += item.Size
		ds.HeavyBytes += item.Size
		byProd[item.Product] = ds
	}

	s.statsMu.Lock()
	s.hotBytes = hotTotal
	s.heavyBytes = heavyTotal
	s.cacheBytes = hotTotal + heavyTotal
	s.cachedFiles = len(hotItems) + len(heavyItems)
	s.diskByProduct = byProd
	if availErr == nil {
		s.diskAvailBytes = avail
		s.writesPausedLowFS = s.opts.MinFreeBytes > 0 && avail < s.opts.MinFreeBytes
	}
	s.statsMu.Unlock()
}

func (s *Store) RecountFromIndexOrDisk() {
	if !s.indexSeeded.Load() {
		s.RecountAndEvict()
		return
	}
	rt := s.CurrentConfig()
	s.recountRuns.Add(1)

	s.cleanupMu.Lock()
	now := time.Now()

	s.indexMu.RLock()
	snap := make(map[string]indexedCacheEntry, len(s.index))
	for k, v := range s.index {
		snap[k] = v
	}
	s.indexMu.RUnlock()

	allItems := make([]DiskItem, 0, len(snap))
	for dataPath, entry := range snap {
		rel, err := filepath.Rel(s.cacheDir, dataPath)
		if err != nil {
			continue
		}
		product, tierOverride := rt.ProductAndTierForRel(rel)
		tier := s.ClassifyCacheTierForConfig(rt, rel, entry.meta.Size, tierOverride)
		if entry.meta.Tier == "hot" || entry.meta.Tier == "heavy" {
			tier = entry.meta.Tier
		}
		item := DiskItem{
			Path:    dataPath,
			RelKey:  rel,
			Product: product,
			Tier:    tier,
			Size:    entry.meta.Size,
			ModTime: entry.dataModTime,
			Expired: isCacheMetaExpired(entry.meta, now),
		}
		if item.Expired {
			s.RemoveCacheItem(item)
			continue
		}
		allItems = append(allItems, item)
	}

	s.evictAndPublishStatsLocked(rt, allItems, nil)
	s.cleanupMu.Unlock()
	s.pruneExpiredCaches(time.Now())
}

func (s *Store) RecountAndEvict() {
	rt := s.CurrentConfig()
	s.recountRuns.Add(1)

	s.cleanupMu.Lock()

	var allItems []DiskItem
	var dirs []string
	now := time.Now()
	staleTmpCutoff := now.Add(-1 * time.Hour)
	reconciled := make(map[string]indexedCacheEntry)

	_ = filepath.WalkDir(s.cacheDir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			if p != s.cacheDir {
				dirs = append(dirs, p)
			}
			return nil
		}
		name := d.Name()
		if strings.HasPrefix(name, ".tmp-") || strings.HasSuffix(name, ".meta.json.tmp") {
			if info, ierr := d.Info(); ierr == nil && info.ModTime().Before(staleTmpCutoff) {
				_ = os.Remove(p)
			}
			return nil
		}
		if strings.HasSuffix(name, "-verified-urls.json") {
			return nil
		}
		if strings.HasSuffix(name, ".meta.json") {
			dataPath := strings.TrimSuffix(p, ".meta.json")
			if _, statErr := os.Stat(dataPath); os.IsNotExist(statErr) {
				_ = os.Remove(p)
			}
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		rel, _ := filepath.Rel(s.cacheDir, p)
		product, tierOverride := rt.ProductAndTierForRel(rel)
		tier := s.ClassifyCacheTierForConfig(rt, rel, info.Size(), tierOverride)
		expired := false

		metaPath := p + ".meta.json"
		if metaInfo, merr := os.Stat(metaPath); merr == nil && metaInfo.Mode().IsRegular() {
			var meta providers.EntryMeta
			haveMeta := false
			if existing, ok := s.lookupIndexEntry(p); ok &&
				metaInfo.Size() == existing.metaSize &&
				metaInfo.ModTime().Equal(existing.metaModTime) {
				meta = existing.meta
				haveMeta = true
			} else if rawMeta, rerr := os.ReadFile(metaPath); rerr == nil {
				s.metaDiskOps.Add(1)
				if jsonUnmarshalMeta(rawMeta, &meta) == nil {
					haveMeta = true
				}
			}
			if haveMeta {
				if meta.Size <= 0 {
					meta.Size = info.Size()
				}
				if meta.Tier == "hot" || meta.Tier == "heavy" {
					tier = meta.Tier
				}
				expired = isCacheMetaExpired(meta, now)
				if !expired {
					reconciled[p] = indexedCacheEntry{
						meta:        meta,
						dataModTime: info.ModTime(),
						metaModTime: metaInfo.ModTime(),
						metaSize:    metaInfo.Size(),
					}
				}
			}
		}

		item := DiskItem{
			Path:    p,
			RelKey:  rel,
			Product: product,
			Tier:    tier,
			Size:    info.Size(),
			ModTime: info.ModTime(),
			Expired: expired,
		}
		if item.Expired {
			s.RemoveCacheItem(item)
			return nil
		}
		allItems = append(allItems, item)
		return nil
	})

	s.indexMu.Lock()
	s.index = reconciled
	s.indexMu.Unlock()
	s.indexSeeded.Store(true)

	s.evictAndPublishStatsLocked(rt, allItems, dirs)
	s.cleanupMu.Unlock()
	s.pruneExpiredCaches(time.Now())
}

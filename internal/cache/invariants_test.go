package cache

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"opl-mirror/internal/providers"
)

func TestMetaTmpUniqueAndAtomicDataMetaPair(t *testing.T) {
	dir := t.TempDir()
	cc := compileTestCacheConfig(t, "", false)
	st, err := NewStore(dir, Options{
		HotMaxBytes:   16 * 1024 * 1024,
		HeavyMaxBytes: 64 * 1024 * 1024,
	}, cc)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer st.Close()

	relKey := filepath.Join("desktop-releases", "v1", "payload.bin")
	dataPath := filepath.Join(dir, relKey)
	if err := os.MkdirAll(filepath.Dir(dataPath), 0o750); err != nil {
		t.Fatal(err)
	}

	writeVersion := func(ver int) error {
		body := []byte(fmt.Sprintf("version:%06d", ver))
		tmp, err := os.CreateTemp(filepath.Dir(dataPath), ".tmp-*")
		if err != nil {
			return err
		}
		if _, err := tmp.Write(body); err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
			return err
		}
		if err := tmp.Close(); err != nil {
			_ = os.Remove(tmp.Name())
			return err
		}
		meta := providers.EntryMeta{
			ETag:       fmt.Sprintf("version:%06d", ver),
			Tier:       "hot",
			CachedAt:   time.Now().Unix(),
			TTLSeconds: 300,
			Immutable:  true,
			Size:       int64(len(body)),
		}
		return st.CommitCacheFile(dataPath, tmp.Name(), meta)
	}

	if err := writeVersion(1); err != nil {
		t.Fatal(err)
	}
	_, v1Meta, _, _ := st.ReadFreshOrStale(relKey)

	// Guard against stale prewarm metadata overwriting a newer commit.
	if err := writeVersion(2); err != nil {
		t.Fatal(err)
	}
	updated, err := st.RenewCachedMetaTimestampIfMatch(dataPath, v1Meta, v1Meta)
	if err != nil {
		t.Fatalf("RenewCachedMetaTimestampIfMatch unexpected error: %v", err)
	}
	if updated {
		t.Fatal("stale prewarm metadata must not overwrite newer committed version")
	}
	_, afterMeta, _, _ := st.ReadFreshOrStale(relKey)
	if afterMeta.ETag != "version:000002" {
		t.Fatalf("expected version:000002 preserved, got %q", afterMeta.ETag)
	}

	// Concurrent commit / meta renew / reader stress checking zero torn pairs.
	var stop atomic.Bool
	var wg sync.WaitGroup
	var errCh = make(chan error, 4)

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 3; i < 63; i++ {
			if err := writeVersion(i); err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
		}
		stop.Store(true)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			_, meta, _, ok := st.ReadFreshOrStale(relKey)
			if !ok {
				continue
			}
			_, _ = st.RenewCachedMetaTimestampIfMatch(dataPath, meta, meta)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			unlock := st.lockPathRead(dataPath)
			raw, rerr := os.ReadFile(dataPath)
			metaBytes, merr := os.ReadFile(dataPath + ".meta.json")
			unlock()
			if rerr != nil || merr != nil {
				continue
			}
			if !strings.Contains(string(metaBytes), string(raw)) {
				select {
				case errCh <- fmt.Errorf("torn cache pair: data=%q meta=%s", string(raw), string(metaBytes)):
				default:
				}
				return
			}
		}
	}()

	wg.Wait()
	st.WaitBackground()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	entries, err := os.ReadDir(filepath.Dir(dataPath))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".meta-") || strings.Contains(e.Name(), ".meta.json.tmp") {
			t.Fatalf("leftover temp meta file: %s", e.Name())
		}
	}
}

func TestComparePrereleaseTokensTransitive(t *testing.T) {
	versions := []string{
		"1.0.0-0",
		"1.0.0-2",
		"1.0.0-10",
		"1.0.0-9999999999999999999999999",
		"1.0.0-10a",
		"1.0.0-alpha",
		"1.0.0-alpha.1",
		"1.0.0-alpha.beta",
		"1.0.0-beta",
		"1.0.0-beta.2",
		"1.0.0-beta.11",
		"1.0.0",
	}
	// SemVer 2.0.0 §11.4.3 counterexample from INV-S04-23: 2 < 10 < 10a
	if got := CompareVersionStrings("1.0.0-2", "1.0.0-10"); got >= 0 {
		t.Fatalf("expected 1.0.0-2 < 1.0.0-10, got %d", got)
	}
	if got := CompareVersionStrings("1.0.0-10", "1.0.0-10a"); got >= 0 {
		t.Fatalf("expected 1.0.0-10 < 1.0.0-10a, got %d", got)
	}
	if got := CompareVersionStrings("1.0.0-2", "1.0.0-10a"); got >= 0 {
		t.Fatalf("expected 1.0.0-2 < 1.0.0-10a (transitivity), got %d", got)
	}
	// Strict weak order axioms across all pairs/triples.
	for i, a := range versions {
		if CompareVersionStrings(a, a) != 0 {
			t.Fatalf("reflexivity failed for %s", a)
		}
		for j, b := range versions {
			ab := CompareVersionStrings(a, b)
			ba := CompareVersionStrings(b, a)
			if ab != -ba {
				t.Fatalf("antisymmetry failed for (%s,%s): %d vs %d", a, b, ab, ba)
			}
			if i < j && ab >= 0 {
				t.Fatalf("expected %s < %s, got %d", a, b, ab)
			}
			for _, c := range versions {
				bc := CompareVersionStrings(b, c)
				ac := CompareVersionStrings(a, c)
				if ab < 0 && bc < 0 && ac >= 0 {
					t.Fatalf("transitivity failed: %s < %s < %s but cmp(%s,%s)=%d", a, b, c, a, c, ac)
				}
			}
		}
	}
}

func TestStreamWriteQuotaAtomicAndChunkedReserve(t *testing.T) {
	dir := t.TempDir()
	cc := compileTestCacheConfig(t, "", false)
	const mib = int64(1024 * 1024)
	avail := 7000 * mib
	st, err := NewStore(dir, Options{
		MinFreeBytes: 6144 * mib,
		FreeBytesFn:  func(string) (int64, error) { return avail, nil },
	}, cc)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer st.Close()

	// Available headroom = 856 MiB. Two 500 MiB claims must not both succeed.
	ok1, r1, reason1 := st.ClaimStreamWrite("k1", 500*mib)
	if !ok1 || r1 != 500*mib {
		t.Fatalf("first claim failed: ok=%v reserve=%d reason=%s", ok1, r1, reason1)
	}
	if st.HasFreeDiskFor(400 * mib) {
		t.Fatal("HasFreeDiskFor must account for inFlightTmpBytes")
	}
	ok2, _, reason2 := st.ClaimStreamWrite("k2", 500*mib)
	if ok2 || reason2 != "BYPASS-LOW-DISK" {
		t.Fatalf("second claim must fail BYPASS-LOW-DISK, got ok=%v reason=%s", ok2, reason2)
	}
	st.ReleaseStreamWrite("k1", r1)

	// Chunked (-1) streams must reserve UnknownStreamReserveBytes (64 MiB), not 0.
	okC, rC, reasonC := st.ClaimStreamWrite("chunked-1", -1)
	if !okC || rC != UnknownStreamReserveBytes {
		t.Fatalf("chunked claim must reserve %d, got ok=%v r=%d reason=%s", UnknownStreamReserveBytes, okC, rC, reasonC)
	}
	if extOK, _ := st.ExtendStreamWrite("chunked-1", 800*mib); !extOK {
		t.Fatal("extending single chunked stream within 856 MiB headroom should succeed")
	}
	if okC2, _, _ := st.ClaimStreamWrite("chunked-2", -1); okC2 {
		t.Fatal("second chunked stream must fail when 800 MiB already reserved out of 856 MiB headroom")
	}
	st.ReleaseStreamWrite("chunked-1", 800*mib)

	// Tight headroom (< 64 MiB): HTTP chunked stream bypasses caching cleanly.
	avail = 6144*mib + 32*mib
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fl, _ := w.(http.Flusher)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("chunked-data-1"))
		if fl != nil {
			fl.Flush()
		}
		_, _ = w.Write([]byte("-part2"))
	}))
	defer up.Close()

	req := httptest.NewRequest(http.MethodGet, "/desktop/releases/chunked.bin", nil)
	rec := httptest.NewRecorder()
	st.ServeCachedStreamOrRange(rec, req, providers.StreamRequest{
		CacheKey:    filepath.Join("desktop-releases", "chunked.bin"),
		UpstreamURL: up.URL + "/chunked.bin",
		TTL:         time.Minute,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 passthrough, got %d", rec.Code)
	}
	if got := rec.Header().Get("X-Cache-Status"); got != "BYPASS-LOW-DISK" {
		t.Fatalf("expected BYPASS-LOW-DISK for chunked stream under tight headroom, got %q", got)
	}
}

package cache

import (
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"opl-mirror/internal/config"
)

const DefaultKeepVersions = 2

var (
	pkgTarballVersionRe = regexp.MustCompile(`^([a-z0-9][a-z0-9._-]*?)-([0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.]+)?)\.tgz$`)
	platTarballFileRe   = regexp.MustCompile(`^([a-z0-9][a-z0-9._-]*?)-([0-9]+\.[0-9]+\.[0-9]+)(?:-(darwin|linux|win32)-(arm64|x64))?\.tgz$`)
	platMetaFileRe      = regexp.MustCompile(`^([0-9]+\.[0-9]+\.[0-9]+)(?:-(darwin|linux|win32)-(arm64|x64))?\.json$`)
	subTrackPrefixRe    = regexp.MustCompile(`^([a-z][a-z0-9_-]*)-(v?[0-9]+\.[0-9]+\.[0-9]+.*)$`)
	semverExtractRe     = regexp.MustCompile(`^v?([0-9]+)\.([0-9]+)\.([0-9]+)(?:-([0-9A-Za-z.-]+))?`)
)

type parsedSemver struct {
	valid      bool
	subTrack   string
	major      int
	minor      int
	patch      int
	prerelease string
}

func splitSubTrackTag(raw string) (subTrack string, stripped string) {
	s := strings.TrimSpace(raw)
	if m := subTrackPrefixRe.FindStringSubmatch(s); m != nil {
		return m[1], m[2]
	}
	return "default", s
}

func parseLooseSemver(raw string) parsedSemver {
	subTrack, s := splitSubTrackTag(raw)
	m := semverExtractRe.FindStringSubmatch(s)
	if m == nil {
		return parsedSemver{}
	}
	maj, _ := strconv.Atoi(m[1])
	min, _ := strconv.Atoi(m[2])
	pat, _ := strconv.Atoi(m[3])
	return parsedSemver{
		valid:      true,
		subTrack:   subTrack,
		major:      maj,
		minor:      min,
		patch:      pat,
		prerelease: m[4],
	}
}

func isAllASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func compareNumericTokenStrings(a, b string) int {
	a = strings.TrimLeft(a, "0")
	b = strings.TrimLeft(b, "0")
	if len(a) != len(b) {
		if len(a) > len(b) {
			return 1
		}
		return -1
	}
	if a == b {
		return 0
	}
	if a > b {
		return 1
	}
	return -1
}

func comparePrereleaseTokens(a, b string) int {
	if a == b {
		return 0
	}
	if a == "" {
		return 1
	}
	if b == "" {
		return -1
	}
	ap := strings.FieldsFunc(a, func(r rune) bool { return r == '.' || r == '-' })
	bp := strings.FieldsFunc(b, func(r rune) bool { return r == '.' || r == '-' })
	for i := 0; i < len(ap) && i < len(bp); i++ {
		aNum := isAllASCIIDigits(ap[i])
		bNum := isAllASCIIDigits(bp[i])
		switch {
		case aNum && bNum:
			if cmp := compareNumericTokenStrings(ap[i], bp[i]); cmp != 0 {
				return cmp
			}
		case aNum && !bNum:
			// SemVer 2.0.0 §11.4.3: numeric identifiers always have lower precedence than non-numeric.
			return -1
		case !aNum && bNum:
			return 1
		case ap[i] != bp[i]:
			if ap[i] > bp[i] {
				return 1
			}
			return -1
		}
	}
	if len(ap) > len(bp) {
		return 1
	}
	if len(ap) < len(bp) {
		return -1
	}
	return 0
}

func versionEpochForMaxCalverMajor(calverMaxMajor int, sv parsedSemver) int {
	if !sv.valid || calverMaxMajor <= 0 {
		return 0
	}
	if sv.major >= 1 && sv.major <= calverMaxMajor {
		return 1
	}
	return 0
}

func CompareVersionStrings(a, b string) int {
	return CompareVersionStringsWithCalverCap(0, a, b)
}

func CompareVersionStringsWithCalverCap(calverMaxMajor int, a, b string) int {
	sa := parseLooseSemver(a)
	sb := parseLooseSemver(b)
	if sa.valid && sb.valid {
		ea := versionEpochForMaxCalverMajor(calverMaxMajor, sa)
		eb := versionEpochForMaxCalverMajor(calverMaxMajor, sb)
		if ea != eb {
			if ea > eb {
				return 1
			}
			return -1
		}
		if sa.major != sb.major {
			if sa.major > sb.major {
				return 1
			}
			return -1
		}
		if sa.minor != sb.minor {
			if sa.minor > sb.minor {
				return 1
			}
			return -1
		}
		if sa.patch != sb.patch {
			if sa.patch > sb.patch {
				return 1
			}
			return -1
		}
		return comparePrereleaseTokens(sa.prerelease, sb.prerelease)
	}
	if sa.valid != sb.valid {
		if sa.valid {
			return 1
		}
		return -1
	}
	return strings.Compare(a, b)
}

func isRollingVersionLabel(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "", "latest", "main", "master", "stable", "canary", "nightly", "dev":
		return true
	default:
		return false
	}
}

func inferPlatformFromFilename(raw string) string {
	lu := strings.ToLower(raw)
	hasLinux := strings.Contains(lu, "linux")
	hasWin := strings.Contains(lu, "windows") || strings.Contains(lu, "win32") || (strings.HasSuffix(lu, ".zip") && strings.Contains(lu, "win"))
	hasDarwin := strings.Contains(lu, "darwin") || strings.Contains(lu, "macos") || strings.Contains(lu, "mac-") || strings.Contains(lu, "/mac/")
	hasArm64 := strings.Contains(lu, "arm64") || strings.Contains(lu, "aarch64")
	hasX64 := strings.Contains(lu, "x86_64") || strings.Contains(lu, "amd64") || strings.Contains(lu, "x64")

	switch {
	case hasLinux && hasArm64:
		return "linux-arm64"
	case hasLinux && hasX64:
		return "linux-x64"
	case hasWin && hasArm64:
		return "win32-arm64"
	case hasWin && hasX64:
		return "win32-x64"
	case hasDarwin && hasArm64:
		return "darwin-arm64"
	case hasDarwin && hasX64:
		return "darwin-x64"
	default:
		return "unknown"
	}
}

func classifyRuntimeDepsSubpath(rtpfx string, rparts []string) (string, string) {
	if len(rparts) == 2 && rparts[0] == "codex" {
		if m := platTarballFileRe.FindStringSubmatch(rparts[1]); m != nil {
			plat := "root"
			if m[3] != "" && m[4] != "" {
				plat = m[3] + "-" + m[4]
			}
			return rtpfx + ":codex:" + plat, m[2]
		}
	}
	if len(rparts) == 3 && rparts[0] == "npm" && rparts[2] != "latest.json" {
		if m := platMetaFileRe.FindStringSubmatch(rparts[2]); m != nil {
			plat := "root"
			if m[2] != "" && m[3] != "" {
				plat = m[2] + "-" + m[3]
			}
			return rtpfx + ":npm-meta:" + rparts[1] + ":" + plat, m[1]
		}
		if strings.HasSuffix(rparts[2], ".json") {
			return rtpfx + ":npm-meta:" + rparts[1], strings.TrimSuffix(rparts[2], ".json")
		}
	}
	if len(rparts) == 2 && strings.HasSuffix(rparts[1], ".tgz") {
		if m := pkgTarballVersionRe.FindStringSubmatch(rparts[1]); m != nil {
			return rtpfx + ":npm-pkg:" + m[1], m[2]
		}
	}
	if len(rparts) == 4 && rparts[0] == "tools" {
		return rtpfx + ":tool:" + rparts[1] + ":" + rparts[2], rparts[3]
	}
	if len(rparts) == 4 && rparts[0] == "agy" && rparts[1] == "blobs" {
		return rtpfx + ":cask:" + inferPlatformFromFilename(rparts[3]), rparts[2]
	}
	return "", ""
}

func releaseAssetTrack(asset string) string {
	lu := strings.ToLower(strings.TrimSpace(asset))
	switch {
	case strings.HasSuffix(lu, ".dmg") || strings.HasSuffix(lu, ".pkg") || strings.HasSuffix(lu, ".delta"):
		return "macos"
	case strings.HasSuffix(lu, ".exe") || strings.HasSuffix(lu, ".msi") || strings.HasSuffix(lu, ".msix"):
		return "windows"
	case strings.HasSuffix(lu, ".appimage") || strings.HasSuffix(lu, ".deb") || strings.HasSuffix(lu, ".rpm"):
		return "linux"
	case strings.HasSuffix(lu, ".ipk"):
		return "ipk"
	case strings.HasSuffix(lu, ".apk"):
		return "apk"
	default:
		return "default"
	}
}

func ClassifyVersionedFamily(rt *config.CompiledConfig, relKey string) (family, version string, heavyPrerelease bool, calverMaxMajor int) {
	slash := strings.TrimPrefix(filepath.ToSlash(relKey), "/")
	parts := strings.Split(slash, "/")
	if len(parts) < 2 {
		return "", "", false, 0
	}

	if rt != nil {
		for pfx, calCap := range rt.ReleaseTrackCaps {
			if strings.HasPrefix(slash, pfx+"/") {
				rest := strings.Split(strings.TrimPrefix(slash, pfx+"/"), "/")
				if len(rest) >= 2 {
					tag := rest[0]
					if isRollingVersionLabel(tag) {
						return "", "", false, 0
					}
					subTrack, _ := splitSubTrackTag(tag)
					sv := parseLooseSemver(tag)
					fam := "rel:" + pfx + ":" + subTrack
					if subTrack == "default" {
						if track := releaseAssetTrack(rest[len(rest)-1]); track != "default" {
							fam += ":" + track
						}
					}
					return fam, tag, sv.valid && sv.prerelease != "", calCap
				}
			}
		}
		for _, rtpfx := range rt.RuntimeCachePrefixes {
			if strings.HasPrefix(slash, rtpfx+"/") {
				rparts := strings.Split(strings.TrimPrefix(slash, rtpfx+"/"), "/")
				if fam, ver := classifyRuntimeDepsSubpath(rtpfx, rparts); fam != "" {
					return fam, ver, false, 0
				}
				return "", "", false, 0
			}
		}
		for _, tm := range rt.VersionMatchers {
			m := tm.Re.FindStringSubmatch(slash)
			if m == nil {
				continue
			}
			if tm.AssetTarball {
				asset := m[tm.AssetIdx]
				if pm := pkgTarballVersionRe.FindStringSubmatch(asset); pm != nil {
					group := tm.FamilyBase
					for _, gi := range tm.GroupIdxs {
						group += ":" + m[gi]
					}
					return "tgz:" + group + ":" + pm[1], pm[2], false, 0
				}
				continue
			}
			ver := m[tm.VerIdx]
			if isRollingVersionLabel(ver) {
				return "", "", false, 0
			}
			fam := tm.FamilyBase
			for _, gi := range tm.GroupIdxs {
				fam += ":" + m[gi]
			}
			subTrack, _ := splitSubTrackTag(ver)
			if subTrack != "default" {
				fam += ":" + subTrack
			}
			sv := parseLooseSemver(ver)
			return fam, ver, sv.valid && sv.prerelease != "", tm.CalverMaxMajor
		}
	}

	top := parts[0]
	if (top == "releases" || strings.HasSuffix(top, "-releases")) && len(parts) >= 3 && !isRollingVersionLabel(parts[1]) {
		subTrack, _ := splitSubTrackTag(parts[1])
		sv := parseLooseSemver(parts[1])
		fam := "rel:" + top + ":" + subTrack
		if subTrack == "default" {
			if track := releaseAssetTrack(parts[len(parts)-1]); track != "default" {
				fam += ":" + track
			}
		}
		return fam, parts[1], sv.valid && sv.prerelease != "", 0
	}
	if strings.HasSuffix(parts[len(parts)-1], ".tgz") {
		if pm := pkgTarballVersionRe.FindStringSubmatch(parts[len(parts)-1]); pm != nil {
			dirKey := strings.Join(parts[:len(parts)-1], "/")
			return "tgz:" + dirKey + ":" + pm[1], pm[2], false, 0
		}
	}
	return "", "", false, 0
}

type versionGroupMeta struct {
	version        string
	latestModTime  time.Time
	isSemver       bool
	isPrerelease   bool
	hasHeavyAssets bool
	calverMaxMajor int
}

func PruneSupersededVersions(rt *config.CompiledConfig, items []DiskItem, keepN int, removeFn func(DiskItem)) ([]DiskItem, int64) {
	if keepN <= 0 || len(items) == 0 {
		var total int64
		for _, it := range items {
			total += it.Size
		}
		return items, total
	}

	families := make(map[string]map[string]*versionGroupMeta)
	itemFamily := make([]string, len(items))
	itemVersion := make([]string, len(items))

	for i, it := range items {
		fam, ver, isPre, calCap := ClassifyVersionedFamily(rt, it.RelKey)
		if fam == "" || ver == "" {
			continue
		}
		itemFamily[i] = fam
		itemVersion[i] = ver
		byVer, ok := families[fam]
		if !ok {
			byVer = make(map[string]*versionGroupMeta)
			families[fam] = byVer
		}
		gm, exists := byVer[ver]
		if !exists {
			sv := parseLooseSemver(ver)
			gm = &versionGroupMeta{
				version:        ver,
				latestModTime:  it.ModTime,
				isSemver:       sv.valid,
				isPrerelease:   isPre || (sv.valid && sv.prerelease != ""),
				calverMaxMajor: calCap,
			}
			byVer[ver] = gm
		} else {
			if it.ModTime.After(gm.latestModTime) {
				gm.latestModTime = it.ModTime
			}
			if calCap > gm.calverMaxMajor {
				gm.calverMaxMajor = calCap
			}
		}
		if it.Tier == "heavy" {
			gm.hasHeavyAssets = true
		}
	}

	evictSet := make(map[string]bool)
	for fam, byVer := range families {
		if len(byVer) <= 1 {
			continue
		}
		versions := make([]*versionGroupMeta, 0, len(byVer))
		hasStable := false
		calCap := 0
		for _, gm := range byVer {
			if gm.isSemver && !gm.isPrerelease {
				hasStable = true
			}
			if gm.calverMaxMajor > calCap {
				calCap = gm.calverMaxMajor
			}
			versions = append(versions, gm)
		}
		sort.Slice(versions, func(i, j int) bool {
			vi, vj := versions[i], versions[j]
			if vi.isSemver && vj.isSemver {
				if cmp := CompareVersionStringsWithCalverCap(calCap, vi.version, vj.version); cmp != 0 {
					return cmp > 0
				}
			}
			if !vi.latestModTime.Equal(vj.latestModTime) {
				return vi.latestModTime.After(vj.latestModTime)
			}
			return vi.version > vj.version
		})

		keptStableOrAny := 0
		keptHeavyPrerelease := 0
		for _, gm := range versions {
			if gm.isPrerelease && gm.hasHeavyAssets {
				if hasStable && CompareVersionStringsWithCalverCap(calCap, versions[0].version, gm.version) > 0 && !versions[0].isPrerelease {
					evictSet[fam+"\x00"+gm.version] = true
					continue
				}
				if keptHeavyPrerelease >= 1 || keptStableOrAny >= keepN {
					evictSet[fam+"\x00"+gm.version] = true
					continue
				}
				keptHeavyPrerelease++
				keptStableOrAny++
				continue
			}
			if keptStableOrAny >= keepN {
				evictSet[fam+"\x00"+gm.version] = true
				continue
			}
			keptStableOrAny++
		}
	}

	if len(evictSet) == 0 {
		var total int64
		for _, it := range items {
			total += it.Size
		}
		return items, total
	}

	kept := items[:0]
	var remaining int64
	for i, it := range items {
		fam := itemFamily[i]
		if fam != "" && evictSet[fam+"\x00"+itemVersion[i]] {
			removeFn(it)
			continue
		}
		kept = append(kept, it)
		remaining += it.Size
	}
	return kept, remaining
}

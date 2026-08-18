// Package versionstamp handles SurrealDB change-feed versionstamps.
//
// SurrealDB versionstamps are monotonically increasing u64 values, global
// across all tables in a database (not per-table), assigned at commit time.
// That global ordering is what lets surfeed merge SHOW CHANGES output from
// multiple tables into a single correct replication order without any
// per-key partitioning.
package versionstamp

// T is a SurrealDB change-feed versionstamp. Always decode it directly into
// a uint64 field (never via interface{}/float64) — values observed in the
// wild exceed 2^53 and would silently lose precision through a float64
// intermediate.
type T uint64

// Zero is the versionstamp used to request the full change-feed history.
const Zero T = 0

// Less reports whether v sorts strictly before o.
func (v T) Less(o T) bool { return v < o }

// Max returns the larger of a and b.
func Max(a, b T) T {
	if a > b {
		return a
	}
	return b
}

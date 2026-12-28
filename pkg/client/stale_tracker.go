package client

import (
	"sync"
)

type versionRecord struct {
	highestDBVersion    int64
	highestAckedVersion int64
}

// StaleTracker tracks DB write completions and delete acknowledgements to detect stale reads
// according to design doc §4.3.
type StaleTracker struct {
	mu      sync.RWMutex
	records map[string]versionRecord
}

// NewStaleTracker creates a new StaleTracker.
func NewStaleTracker() *StaleTracker {
	return &StaleTracker{
		records: make(map[string]versionRecord),
	}
}

// RecordDBWrite records that a DB update returned newVersion without erasing
// prior acknowledged delete versions.
func (s *StaleTracker) RecordDBWrite(key string, version int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	rec := s.records[key]
	if version > rec.highestDBVersion {
		rec.highestDBVersion = version
	}
	s.records[key] = rec
}

// MarkDeleteAcknowledged records that the cache DELETE for version has been successfully applied.
func (s *StaleTracker) MarkDeleteAcknowledged(key string, version int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	rec := s.records[key]
	if version > rec.highestDBVersion {
		rec.highestDBVersion = version
	}
	if version > rec.highestAckedVersion {
		rec.highestAckedVersion = version
	}
	s.records[key] = rec
}

// AckedVersion returns the highest version whose cache delete was acknowledged
// for key (0 if none).
func (s *StaleTracker) AckedVersion(key string) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.records[key].highestAckedVersion
}

// CheckStaleWithBaseline compares a read version against both the current highest
// DB version and the acknowledged version observed before the read began.
// Using ackedBeforeRead prevents a concurrent write+delete ack from causing a
// false StaleReadsAfterAck.
func (s *StaleTracker) CheckStaleWithBaseline(key string, readVersion, ackedBeforeRead int64) (isStale bool, afterAck bool) {
	s.mu.RLock()
	rec := s.records[key]
	s.mu.RUnlock()

	isStale = readVersion < rec.highestDBVersion || readVersion < ackedBeforeRead
	afterAck = readVersion < ackedBeforeRead
	return isStale, afterAck
}

// CheckStale compares a read version against the highest acknowledged/in-flight DB versions.
// Returns:
// - isStale: true if readVersion < highest DB version.
// - afterAck: true if readVersion < highest acknowledged delete version (defect / lost tombstone).
func (s *StaleTracker) CheckStale(key string, readVersion int64) (isStale bool, afterAck bool) {
	s.mu.RLock()
	rec := s.records[key]
	s.mu.RUnlock()

	return readVersion < rec.highestDBVersion, readVersion < rec.highestAckedVersion
}

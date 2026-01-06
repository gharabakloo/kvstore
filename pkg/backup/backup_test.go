package backup

import (
	"os"
	"path/filepath"
	"testing"
)

func TestBackupAndRestore(t *testing.T) {
	// Create temp directories
	dataDir, err := os.MkdirTemp("", "backup_test_data")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dataDir)

	backupDir, err := os.MkdirTemp("", "backup_test_backup")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(backupDir)

	// Create manager
	mgr := NewManager("test-node", dataDir)

	// Create test data
	testEntries := []*Entry{
		{Key: []byte("key1"), Value: []byte("value1"), Timestamp: 1000},
		{Key: []byte("key2"), Value: []byte("value2"), Timestamp: 2000},
		{Key: []byte("key3"), Value: []byte("value3"), Timestamp: 3000},
	}

	// Mock data source
	source := &mockDataSource{entries: testEntries}

	// Test backup
	backupPath := filepath.Join(backupDir, "test.backup")
	t.Run("Backup", func(t *testing.T) {
		stats, err := mgr.Backup(source, BackupOptions{
			OutputPath:  backupPath,
			Compression: false,
		})
		if err != nil {
			t.Fatalf("Backup failed: %v", err)
		}

		if stats.EntryCount != 3 {
			t.Errorf("Expected 3 entries, got %d", stats.EntryCount)
		}

		// Verify files exist
		if _, err := os.Stat(backupPath); os.IsNotExist(err) {
			t.Error("Backup file not created")
		}
		if _, err := os.Stat(backupPath + ".meta"); os.IsNotExist(err) {
			t.Error("Backup metadata file not created")
		}
	})

	// Test backup with compression
	compressedPath := filepath.Join(backupDir, "test_compressed.backup")
	t.Run("BackupCompressed", func(t *testing.T) {
		stats, err := mgr.Backup(source, BackupOptions{
			OutputPath:  compressedPath,
			Compression: true,
		})
		if err != nil {
			t.Fatalf("Backup failed: %v", err)
		}

		if stats.Compression != "gzip" {
			t.Errorf("Expected gzip compression, got %s", stats.Compression)
		}
	})

	// Test validation
	t.Run("Validate", func(t *testing.T) {
		result, err := mgr.ValidateBackup(backupPath)
		if err != nil {
			t.Fatalf("Validate failed: %v", err)
		}

		if !result.Valid {
			t.Errorf("Backup should be valid: %s", result.Error)
		}
	})

	// Test restore
	t.Run("Restore", func(t *testing.T) {
		sink := &mockDataSink{}

		stats, err := mgr.Restore(sink, RestoreOptions{
			InputPath: backupPath,
		})
		if err != nil {
			t.Fatalf("Restore failed: %v", err)
		}

		if stats.EntriesAdded != 3 {
			t.Errorf("Expected 3 entries added, got %d", stats.EntriesAdded)
		}

		if len(sink.entries) != 3 {
			t.Errorf("Expected 3 entries in sink, got %d", len(sink.entries))
		}
	})

	// Test restore with dry run
	t.Run("RestoreDryRun", func(t *testing.T) {
		sink := &mockDataSink{}

		stats, err := mgr.Restore(sink, RestoreOptions{
			InputPath: backupPath,
			DryRun:    true,
		})
		if err != nil {
			t.Fatalf("Restore failed: %v", err)
		}

		if stats.EntriesAdded != 3 {
			t.Errorf("Expected 3 entries added, got %d", stats.EntriesAdded)
		}

		if len(sink.entries) != 0 {
			t.Errorf("DryRun should not add entries, got %d", len(sink.entries))
		}
	})

	// Test restore compressed
	t.Run("RestoreCompressed", func(t *testing.T) {
		sink := &mockDataSink{}

		stats, err := mgr.Restore(sink, RestoreOptions{
			InputPath: compressedPath,
		})
		if err != nil {
			t.Fatalf("Restore failed: %v", err)
		}

		if stats.EntriesAdded != 3 {
			t.Errorf("Expected 3 entries added, got %d", stats.EntriesAdded)
		}
	})

	// Test list backups
	t.Run("ListBackups", func(t *testing.T) {
		backups, err := mgr.ListBackups(backupDir)
		if err != nil {
			t.Fatalf("ListBackups failed: %v", err)
		}

		if len(backups) != 2 {
			t.Errorf("Expected 2 backups, got %d", len(backups))
		}
	})
}

func TestBackupWithTombstones(t *testing.T) {
	dataDir, err := os.MkdirTemp("", "backup_tombstone_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dataDir)

	mgr := NewManager("test-node", dataDir)

	// Include tombstones
	source := &mockDataSource{
		entries: []*Entry{
			{Key: []byte("key1"), Value: []byte("value1"), Timestamp: 1000},
			{Key: []byte("key2"), Value: []byte("value2"), Timestamp: 2000, Tombstone: true},
			{Key: []byte("key3"), Value: []byte("value3"), Timestamp: 3000},
		},
	}

	backupPath := filepath.Join(dataDir, "tombstone.backup")
	stats, err := mgr.Backup(source, BackupOptions{
		OutputPath: backupPath,
	})
	if err != nil {
		t.Fatalf("Backup failed: %v", err)
	}

	// Tombstones should be excluded
	if stats.EntryCount != 2 {
		t.Errorf("Expected 2 entries (excluding tombstone), got %d", stats.EntryCount)
	}
}

func TestBackupProgress(t *testing.T) {
	dataDir, err := os.MkdirTemp("", "backup_progress_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dataDir)

	mgr := NewManager("test-node", dataDir)

	// Initially no operation in progress
	progress := mgr.Progress()
	if progress.InProgress {
		t.Error("Should not be in progress initially")
	}
}

func TestBackupChecksumVerification(t *testing.T) {
	dataDir, err := os.MkdirTemp("", "backup_checksum_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dataDir)

	mgr := NewManager("test-node", dataDir)

	source := &mockDataSource{
		entries: []*Entry{
			{Key: []byte("key1"), Value: []byte("value1"), Timestamp: 1000},
		},
	}

	backupPath := filepath.Join(dataDir, "checksum.backup")
	_, err = mgr.Backup(source, BackupOptions{OutputPath: backupPath})
	if err != nil {
		t.Fatalf("Backup failed: %v", err)
	}

	// Corrupt the backup file
	data, _ := os.ReadFile(backupPath)
	data[len(data)-1] ^= 0xFF // Flip bits
	os.WriteFile(backupPath, data, 0644)

	// Validation should fail
	result, err := mgr.ValidateBackup(backupPath)
	if err != nil {
		t.Fatalf("Validate error: %v", err)
	}
	if result.Valid {
		t.Error("Corrupted backup should be invalid")
	}
}

// Mock implementations

type mockDataSource struct {
	entries []*Entry
}

func (m *mockDataSource) AllEntries() ([]*Entry, error) {
	return m.entries, nil
}

type mockDataSink struct {
	entries []BackupEntry
}

func (m *mockDataSink) PutWithTimestamp(key, value []byte, timestamp int64) error {
	m.entries = append(m.entries, BackupEntry{
		Key:       key,
		Value:     value,
		Timestamp: timestamp,
	})
	return nil
}

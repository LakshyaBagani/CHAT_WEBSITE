package report

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// ExportFile says that a folder is complete. The scripts in deploy/aws delete
// nothing before they have seen it.
const ExportFile = "export.json"

// Export is the list of all files of a run.
type Export struct {
	RunID   string    `json:"run_id"`
	Verdict string    `json:"verdict"`
	Written time.Time `json:"written"`
	Files   []File    `json:"files"`
}

// File is one of them.
type File struct {
	Path   string `json:"path"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

// WriteExport lists all files of the folders, which lie in dir.
func WriteExport(dir string, r *Report, folders ...string) error {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return fmt.Errorf("export: %w", err)
	}
	e := Export{RunID: r.Manifest.RunID, Verdict: string(r.Result.Verdict), Written: time.Now().UTC()}
	for _, folder := range folders {
		if folder == "" {
			continue
		}
		if folder, err = filepath.Abs(folder); err != nil { // Rel cannot mix the two kinds
			return fmt.Errorf("export: %w", err)
		}
		err := filepath.WalkDir(folder, func(path string, d fs.DirEntry, err error) error {
			if err != nil || !d.Type().IsRegular() {
				return err
			}
			f, err := sum(path)
			if err != nil {
				return err
			}
			if f.Path, err = filepath.Rel(dir, path); err != nil {
				return err
			}
			e.Files = append(e.Files, f)
			return nil
		})
		if err != nil {
			return fmt.Errorf("export: %w", err)
		}
	}
	raw, err := json.MarshalIndent(e, "", "  ")
	if err != nil {
		return fmt.Errorf("export: %w", err)
	}
	path := filepath.Join(dir, ExportFile)
	if err := os.WriteFile(path+".new", append(raw, '\n'), 0o600); err != nil {
		return fmt.Errorf("export: %w", err)
	}
	return os.Rename(path+".new", path)
}

func sum(path string) (File, error) {
	in, err := os.Open(path)
	if err != nil {
		return File{}, err
	}
	defer func() { _ = in.Close() }()
	h := sha256.New()
	n, err := io.Copy(h, in)
	return File{Bytes: n, SHA256: hex.EncodeToString(h.Sum(nil))}, err
}

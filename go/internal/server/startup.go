package server

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// LoadSchemaFile reads a JSON schema file and creates all tables in srv.
//
// The file may contain a single schema object or a JSON array of schema
// objects. It returns the created table names in order.
func LoadSchemaFile(s *Server, path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read schema file %s: %w", path, err)
	}
	data = []byte(strings.TrimSpace(string(data)))
	if len(data) == 0 {
		return nil, fmt.Errorf("schema file %s is empty", path)
	}
	var docs []json.RawMessage
	if data[0] == '[' {
		if err := json.Unmarshal(data, &docs); err != nil {
			return nil, fmt.Errorf("parse schema file %s: %w", path, err)
		}
	} else {
		var one json.RawMessage
		if err := json.Unmarshal(data, &one); err != nil {
			return nil, fmt.Errorf("parse schema file %s: %w", path, err)
		}
		docs = []json.RawMessage{one}
	}
	names := make([]string, 0, len(docs))
	for i, doc := range docs {
		name, ae := s.AddTableSchema(doc)
		if ae != nil {
			return names, fmt.Errorf("schema %d in %s: %s: %s", i, path, ae.Code, ae.Message)
		}
		names = append(names, name)
	}
	return names, nil
}

// PreloadDataDir loads every sorted <table>.ndjson file in dir into the
// existing table named <table> and returns the number of rows loaded per
// table. Tables must already exist (created via --schema-file or the API).
func PreloadDataDir(eng Engine, dir string) (map[string]int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read data dir %s: %w", dir, err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	counts := make(map[string]int)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".ndjson") {
			continue
		}
		table := strings.TrimSuffix(name, ".ndjson")
		if table == "" {
			continue
		}
		before, err := eng.Stats()
		if err != nil {
			return counts, fmt.Errorf("stats before loading %s: %w", name, err)
		}
		if _, ok := before.TableLiveRows[table]; !ok {
			return counts, fmt.Errorf("data file %s: table %q does not exist (define it in the schema file first)", name, table)
		}
		path := filepath.Join(dir, name)
		if err := eng.LoadNDJSON(table, path); err != nil {
			return counts, fmt.Errorf("load %s into table %q: %w", path, table, err)
		}
		after, err := eng.Stats()
		if err != nil {
			return counts, fmt.Errorf("stats after loading %s: %w", name, err)
		}
		counts[table] = after.TableLiveRows[table] - before.TableLiveRows[table]
	}
	return counts, nil
}

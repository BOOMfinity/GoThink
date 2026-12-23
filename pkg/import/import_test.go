package _import

import "testing"

func TestParseTarFilePath(t *testing.T) {
	for _, path := range []string{"bot/levels/chunk-12.json", `bot\levels\chunk-12.json`} {
		info := parseTarFilePath(path)
		if info == nil || info.database != "bot" || info.table != "levels" || info.typ != FileChunk || info.chunkID != "12" {
			t.Errorf("%s: %+v", path, info)
		}
	}
}

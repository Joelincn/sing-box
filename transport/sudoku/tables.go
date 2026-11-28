package sudoku

import (
	"encoding/hex"
	"strings"
	"sync"

	"filippo.io/edwards25519"

	"github.com/sagernet/sing-box/transport/sudoku/crypto"
	"github.com/sagernet/sing-box/transport/sudoku/obfs/sudoku"
)

type tableCacheKey struct {
	key     string
	mode    string
	pattern string
}

var tableCache sync.Map

func cachedTable(key string, mode string, customPattern string) (*sudoku.Table, error) {
	cacheKey := tableCacheKey{
		key:     key,
		mode:    strings.ToLower(strings.TrimSpace(mode)),
		pattern: strings.ToLower(strings.TrimSpace(customPattern)),
	}
	if v, ok := tableCache.Load(cacheKey); ok {
		return v.(*sudoku.Table), nil
	}
	t, err := sudoku.NewTableWithCustom(key, mode, customPattern)
	if err != nil {
		return nil, err
	}
	actual, _ := tableCache.LoadOrStore(cacheKey, t)
	return actual.(*sudoku.Table), nil
}

// NewTablesWithCustomPatterns builds one or more obfuscation tables from x/v/p custom patterns.
// When customTables is non-empty it overrides customTable (matching upstream Sudoku behavior).
// Directional ascii modes (up_ascii_down_entropy/up_entropy_down_ascii) are handled
// natively by sudoku.NewTableWithCustom: the returned table carries its
// opposite-direction table internally (see Table.OppositeDirection).
func NewTablesWithCustomPatterns(key string, tableType string, customTable string, customTables []string) ([]*sudoku.Table, error) {
	patterns := customTables
	if len(patterns) == 0 && strings.TrimSpace(customTable) != "" {
		patterns = []string{customTable}
	}
	if len(patterns) == 0 {
		patterns = []string{""}
	}

	tables := make([]*sudoku.Table, 0, len(patterns))
	for _, pattern := range patterns {
		t, err := cachedTable(key, tableType, pattern)
		if err != nil {
			return nil, err
		}
		tables = append(tables, t)
	}
	return tables, nil
}

// ClientAEADSeed returns a canonical "seed" that is stable between client private key material and server public key.
func ClientAEADSeed(key string) string {
	key = strings.TrimSpace(key)
	if key == "" {
		return ""
	}

	b, err := hex.DecodeString(key)
	if err != nil {
		return key
	}

	// 32-byte hex is ambiguous: it can be either a compressed public key or a
	// master private scalar. Official Sudoku runtime accepts public keys directly,
	// so when the bytes already decode as a point, preserve that point verbatim.
	if len(b) == 32 {
		if p, err := new(edwards25519.Point).SetBytes(b); err == nil {
			return hex.EncodeToString(p.Bytes())
		}
	}
	if len(b) != 64 && len(b) != 32 {
		return key
	}
	if recovered, err := crypto.RecoverPublicKey(key); err == nil {
		return crypto.EncodePoint(recovered)
	}
	return key
}

// ServerAEADSeed returns a canonical seed for server-side configuration.
//
// When key is a public key (32-byte compressed point, hex), it returns the canonical point encoding.
// When key is private key material (split/master scalar), it derives and returns the public key.
func ServerAEADSeed(key string) string {
	key = strings.TrimSpace(key)
	if key == "" {
		return ""
	}

	b, err := hex.DecodeString(key)
	if err != nil {
		return key
	}

	// Prefer interpreting 32-byte hex as a public key point, to avoid accidental scalar parsing.
	if len(b) == 32 {
		if p, err := new(edwards25519.Point).SetBytes(b); err == nil {
			return hex.EncodeToString(p.Bytes())
		}
	}

	// Fall back to client-side rules for private key materials / other formats.
	return ClientAEADSeed(key)
}

func GenKeyPair() (privateKey, publicKey string, err error) {
	pair, err := crypto.GenerateMasterKey()
	if err != nil {
		return "", "", err
	}
	privateKey, err = crypto.SplitPrivateKey(pair.Private)
	if err != nil {
		return "", "", err
	}
	publicKey = crypto.EncodePoint(pair.Public)
	return privateKey, publicKey, nil
}

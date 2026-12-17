// Package ids derives stable, bounded identifiers from caller-supplied strings.
package ids

import (
	"crypto/sha256"
	"encoding/hex"
)

// Short returns 16 bytes of the SHA-256 of s as hex. It keeps Temporal workflow and
// update IDs short and safe whatever a sender uses as an event ID.
func Short(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:16])
}

package mediafile

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"fmt"
)

// The format of an encrypted file is that of the app (apps/core/src/files.ts):
// chunks of 1 MiB, each sealed with AES-256-GCM. The nonce is the number of the
// chunk, which is safe because every file has its own key. The extra data marks the
// last chunk, so a file that was cut off does not open.
const (
	// KeySize is that of the key of a file.
	KeySize = 32

	sealedChunk = 1 << 20
	tagSize     = 16
	plainChunk  = sealedChunk - tagSize
)

// ErrSealed means that a file does not open with this key, or was changed.
var ErrSealed = errors.New("mediafile: the encrypted file does not open")

// SealedSize is how large a file is when it is encrypted.
func SealedSize(plain int) int { return plain + tagSize*max((plain+plainChunk-1)/plainChunk, 1) }

func newAEAD(key []byte) (cipher.AEAD, error) {
	if len(key) != KeySize {
		return nil, fmt.Errorf("mediafile: a key has %d bytes and not %d", KeySize, len(key))
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("mediafile: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("mediafile: %w", err)
	}
	return aead, nil
}

// chunk is what goes with chunk i besides the key.
func chunk(i int, last bool) (nonce, extra []byte) {
	nonce, extra = make([]byte, 12), []byte{0}
	binary.BigEndian.PutUint32(nonce[8:], uint32(i))
	if last {
		extra[0] = 1
	}
	return nonce, extra
}

// Seal encrypts a file as a phone does before the upload. The backend never sees
// what is in it. A key is for one file only.
func Seal(data, key []byte) ([]byte, error) {
	aead, err := newAEAD(key)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, SealedSize(len(data)))
	for i := 0; ; i++ {
		n := min(len(data), plainChunk)
		nonce, extra := chunk(i, n == len(data))
		out = aead.Seal(out, nonce, data[:n], extra)
		if data = data[n:]; len(data) == 0 {
			return out, nil
		}
	}
}

// Open is the opposite of Seal.
func Open(sealed, key []byte) ([]byte, error) {
	aead, err := newAEAD(key)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(sealed))
	for i := 0; ; i++ {
		n := min(len(sealed), sealedChunk)
		nonce, extra := chunk(i, n == len(sealed))
		if out, err = aead.Open(out, nonce, sealed[:n], extra); err != nil {
			return nil, ErrSealed
		}
		if sealed = sealed[n:]; len(sealed) == 0 {
			return out, nil
		}
	}
}

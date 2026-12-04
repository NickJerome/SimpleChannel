package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"

	"golang.org/x/crypto/hkdf"
)

// SenderKey represents a sender's encryption key for a channel
type SenderKey struct {
	KeyID    []byte // Unique identifier for this sender key
	Key      []byte // 32-byte symmetric key for AES-GCM
	Epoch    uint32 // Epoch number (incremented on rotation)
	Path     []byte // Path information for ratchet (optional)
}

// EncryptedMessage represents an encrypted message
type EncryptedMessage struct {
	KeyID      []byte // Which sender key was used
	Ciphertext []byte // AES-GCM ciphertext
	Nonce      []byte // 12-byte nonce
}

// GenerateSenderKey generates a new sender key
func GenerateSenderKey() (*SenderKey, error) {
	key := make([]byte, 32) // AES-256
	keyID := make([]byte, 16)

	if _, err := io.ReadFull(rand.Reader, key); err != nil {
		return nil, err
	}
	if _, err := io.ReadFull(rand.Reader, keyID); err != nil {
		return nil, err
	}

	return &SenderKey{
		KeyID: keyID,
		Key:   key,
		Epoch: 0,
	}, nil
}

// Rotate rotates the sender key to a new epoch
func (sk *SenderKey) Rotate() error {
	newKey := make([]byte, 32)
	newKeyID := make([]byte, 16)

	if _, err := io.ReadFull(rand.Reader, newKey); err != nil {
		return err
	}
	if _, err := io.ReadFull(rand.Reader, newKeyID); err != nil {
		return err
	}

	sk.Key = newKey
	sk.KeyID = newKeyID
	sk.Epoch++

	return nil
}

// Encrypt encrypts a message using the sender key
func (sk *SenderKey) Encrypt(plaintext []byte) (*EncryptedMessage, error) {
	block, err := aes.NewCipher(sk.Key)
	if err != nil {
		return nil, err
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}

	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}

	ciphertext := gcm.Seal(nil, nonce, plaintext, nil)

	return &EncryptedMessage{
		KeyID:      sk.KeyID,
		Ciphertext: ciphertext,
		Nonce:      nonce,
	}, nil
}

// Decrypt decrypts a message using the sender key
func Decrypt(em *EncryptedMessage, sk *SenderKey) ([]byte, error) {
	if len(em.KeyID) != len(sk.KeyID) {
		return nil, errors.New("key ID mismatch")
	}
	for i := range em.KeyID {
		if em.KeyID[i] != sk.KeyID[i] {
			return nil, errors.New("key ID mismatch")
		}
	}

	block, err := aes.NewCipher(sk.Key)
	if err != nil {
		return nil, err
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}

	plaintext, err := gcm.Open(nil, em.Nonce, em.Ciphertext, nil)
	if err != nil {
		return nil, err
	}

	return plaintext, nil
}

// DeriveKey derives a key from shared secret using HKDF
func DeriveKey(sharedSecret []byte, info []byte, keyLen int) ([]byte, error) {
	hkdf := hkdf.New(sha256.New, sharedSecret, nil, info)
	key := make([]byte, keyLen)

	if _, err := io.ReadFull(hkdf, key); err != nil {
		return nil, err
	}

	return key, nil
}

// ComputeMAC computes HMAC-SHA256 for message authentication
func ComputeMAC(key, data []byte) ([]byte, error) {
	mac := hmac.New(sha256.New, key)
	if _, err := mac.Write(data); err != nil {
		return nil, err
	}
	return mac.Sum(nil), nil
}

// VerifyMAC verifies HMAC-SHA256
func VerifyMAC(key, data, mac []byte) bool {
	return hmac.Equal(mac, ComputeMACUnsafe(key, data))
}

// ComputeMACUnsafe computes MAC without error (for internal use)
func ComputeMACUnsafe(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(data)
	return mac.Sum(nil)
}
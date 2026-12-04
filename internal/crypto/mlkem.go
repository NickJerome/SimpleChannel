package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/mlkem"
	"crypto/rand"
	"errors"
	"io"
)

// MLKEMKeyPair represents an ML-KEM-768 key pair
type MLKEMKeyPair struct {
	PublicKey  []byte // 1184 bytes
	PrivateKey []byte // 2400 bytes
}

// GenerateMLKEMKeyPair generates a new ML-KEM-768 key pair
func GenerateMLKEMKeyPair() (*MLKEMKeyPair, error) {
	dk, err := mlkem.GenerateKey768()
	if err != nil {
		return nil, err
	}

	ek := dk.EncapsulationKey()

	return &MLKEMKeyPair{
		PublicKey:  ek.Bytes(),
		PrivateKey: dk.Bytes(),
	}, nil
}

// Encapsulate encapsulates a shared secret using the recipient's public key
func Encapsulate(publicKey []byte) (sharedSecret []byte, ciphertext []byte, err error) {
	ek, err := mlkem.NewEncapsulationKey768(publicKey)
	if err != nil {
		return nil, nil, err
	}

	sharedSecret, ciphertext = ek.Encapsulate()
	return sharedSecret, ciphertext, nil
}

// Decapsulate decapsulates a shared secret using the recipient's private key
func Decapsulate(ciphertext []byte, privateKey []byte) ([]byte, error) {
	dk, err := mlkem.NewDecapsulationKey768(privateKey)
	if err != nil {
		return nil, err
	}

	sharedSecret, err := dk.Decapsulate(ciphertext)
	if err != nil {
		return nil, err
	}

	return sharedSecret, nil
}

// DistributeSenderKey distributes a sender key to a recipient using ML-KEM
func DistributeSenderKey(senderKey *SenderKey, recipientPublicKey []byte) ([]byte, error) {
	// Encapsulate a shared secret using recipient's ML-KEM public key
	sharedSecret, ciphertext, err := Encapsulate(recipientPublicKey)
	if err != nil {
		return nil, err
	}

	// Derive an encryption key from the shared secret
	encKey, err := DeriveKey(sharedSecret, []byte("sender-key-distribution"), 32)
	if err != nil {
		return nil, err
	}

	// Encrypt the sender key with the derived key
	block, err := aes.NewCipher(encKey)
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

	// Encrypt sender key data (KeyID + Key + Epoch)
	senderKeyData := append(senderKey.KeyID, senderKey.Key...)
	senderKeyData = append(senderKeyData, []byte{
		byte(senderKey.Epoch >> 24),
		byte(senderKey.Epoch >> 16),
		byte(senderKey.Epoch >> 8),
		byte(senderKey.Epoch),
	}...)

	encrypted := gcm.Seal(nil, nonce, senderKeyData, nil)

	// Return ciphertext + nonce + encrypted sender key
	result := make([]byte, 0, len(ciphertext)+len(nonce)+len(encrypted))
	result = append(result, ciphertext...)
	result = append(result, nonce...)
	result = append(result, encrypted...)

	return result, nil
}

// ReceiveSenderKey receives and decrypts a distributed sender key
func ReceiveSenderKey(distributedKey []byte, recipientPrivateKey []byte) (*SenderKey, error) {
	if len(distributedKey) < 1088+12 {
		return nil, errors.New("invalid distributed key length")
	}

	// Extract ML-KEM ciphertext (1088 bytes)
	ciphertext := distributedKey[:1088]

	// Extract nonce (12 bytes)
	nonce := distributedKey[1088 : 1088+12]

	// Extract encrypted sender key
	encryptedSenderKey := distributedKey[1088+12:]

	// Decapsulate shared secret
	sharedSecret, err := Decapsulate(ciphertext, recipientPrivateKey)
	if err != nil {
		return nil, err
	}

	// Derive decryption key
	decKey, err := DeriveKey(sharedSecret, []byte("sender-key-distribution"), 32)
	if err != nil {
		return nil, err
	}

	// Decrypt sender key
	block, err := aes.NewCipher(decKey)
	if err != nil {
		return nil, err
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}

	senderKeyData, err := gcm.Open(nil, nonce, encryptedSenderKey, nil)
	if err != nil {
		return nil, err
	}

	if len(senderKeyData) < 16+32+4 {
		return nil, errors.New("invalid sender key data length")
	}

	// Parse sender key
	keyID := senderKeyData[:16]
	key := senderKeyData[16 : 16+32]
	epoch := uint32(senderKeyData[16+32])<<24 | uint32(senderKeyData[16+33])<<16 |
		uint32(senderKeyData[16+34])<<8 | uint32(senderKeyData[16+35])

	return &SenderKey{
		KeyID: keyID,
		Key:   key,
		Epoch: epoch,
	}, nil
}
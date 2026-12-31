package delta

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/cnesdata/dumpagent/internal/secrets"
	"go.etcd.io/bbolt"
)

const (
	identityKeyBucket = "identity_key"
	identityKeyCheck  = "check"
	identityContext   = "identity"
	hashContextPrefix = "hash|"
	identityKeySize   = 32
	sealedVersion     = byte(1)
)

// identityCodec seals identities and their hashes deterministically: the nonce is an HMAC of the
// plaintext, so it only repeats when the whole message repeats.
type identityCodec struct {
	aead     cipher.AEAD
	nonceKey []byte
}

func newIdentityCodec(master []byte) (*identityCodec, error) {
	if len(master) != identityKeySize {
		return nil, fmt.Errorf("delta_identity_key=invalid size=%d", len(master))
	}
	encryptionKey, err := hkdf.Key(sha256.New, master, nil, "delta-identity/encryption", 32)
	if err != nil {
		return nil, fmt.Errorf("delta_identity_key=derive: %w", err)
	}
	nonceKey, err := hkdf.Key(sha256.New, master, nil, "delta-identity/nonce", 32)
	if err != nil {
		return nil, fmt.Errorf("delta_identity_key=derive: %w", err)
	}
	block, err := aes.NewCipher(encryptionKey)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &identityCodec{aead: aead, nonceKey: nonceKey}, nil
}

func (c *identityCodec) seal(context string, plain []byte) []byte {
	mac := hmac.New(sha256.New, c.nonceKey)
	mac.Write(binary.BigEndian.AppendUint64(nil, uint64(len(context))))
	mac.Write([]byte(context))
	mac.Write(plain)
	nonce := mac.Sum(nil)[:c.aead.NonceSize()]
	sealed := append([]byte{sealedVersion}, nonce...)
	return c.aead.Seal(sealed, nonce, plain, []byte(context))
}

func (c *identityCodec) open(context string, sealed []byte) ([]byte, error) {
	header := 1 + c.aead.NonceSize()
	if len(sealed) < header || !isSealed(sealed) {
		return nil, errors.New("delta_record=unsealed")
	}
	plain, err := c.aead.Open(nil, sealed[1:header], sealed[header:], []byte(context))
	if err != nil {
		return nil, errors.New("delta_record=unauthenticated")
	}
	return plain, nil
}

// Legacy identities are printable text, so the version byte tells both formats apart.
func isSealed(key []byte) bool { return len(key) > 0 && key[0] == sealedVersion }

func (c *identityCodec) sealRecord(identity, hash []byte) (key, value []byte) {
	return c.seal(identityContext, identity), c.seal(hashContextPrefix+string(identity), hash)
}

func (c *identityCodec) put(b *bbolt.Bucket, identity string, hash []byte) error {
	if identity == "" {
		return bbolt.ErrKeyRequired
	}
	return b.Put(c.sealRecord([]byte(identity), hash))
}

func (c *identityCodec) putAll(b *bbolt.Bucket, hashes map[string][32]byte) error {
	records := make([]record, 0, len(hashes))
	for identity, hash := range hashes {
		if identity == "" {
			return bbolt.ErrKeyRequired
		}
		key, value := c.sealRecord([]byte(identity), hash[:])
		records = append(records, record{key, value})
	}
	return putSorted(b, records)
}

func (c *identityCodec) read(key, value []byte) (string, [32]byte, error) {
	var hash [32]byte
	identity, err := c.open(identityContext, key)
	if err != nil {
		return "", hash, err
	}
	plain, err := c.open(hashContextPrefix+string(identity), value)
	if err != nil {
		return "", hash, err
	}
	copy(hash[:], plain)
	return string(identity), hash, nil
}

func (c *identityCodec) saveCheck(tx *bbolt.Tx) error {
	b, err := tx.CreateBucketIfNotExists([]byte(identityKeyBucket))
	if err != nil {
		return err
	}
	return b.Put([]byte(identityKeyCheck), c.seal(identityKeyCheck, []byte(identityKeyBucket)))
}

func readKeyCheck(db *bbolt.DB) ([]byte, error) {
	var check []byte
	err := db.View(func(tx *bbolt.Tx) error {
		if b := tx.Bucket([]byte(identityKeyBucket)); b != nil {
			check = append([]byte{}, b.Get([]byte(identityKeyCheck))...)
		}
		return nil
	})
	return check, err
}

// openIdentityCodec creates the key only while no record depends on it, so a lost key fails closed.
func openIdentityCodec(db *bbolt.DB, keys *secrets.Store, create bool) (*identityCodec, error) {
	check, err := readKeyCheck(db)
	if err != nil {
		return nil, err
	}
	master, err := loadIdentityKey(keys, create && check == nil)
	if err != nil {
		return nil, err
	}
	codec, err := newIdentityCodec(master)
	if err != nil {
		return nil, err
	}
	if check != nil {
		if _, err := codec.open(identityKeyCheck, check); err != nil {
			return nil, errors.New("delta_identity_key=mismatch")
		}
	}
	return codec, nil
}

func loadIdentityKey(keys *secrets.Store, create bool) ([]byte, error) {
	if keys == nil {
		return nil, errors.New("delta_identity_key=unconfigured")
	}
	encoded, err := keys.Load(secrets.DeltaIdentity)
	if errors.Is(err, secrets.ErrNotSet) && create {
		master := make([]byte, identityKeySize)
		if _, err := rand.Read(master); err != nil {
			return nil, fmt.Errorf("delta_identity_key=generate: %w", err)
		}
		if err := keys.Save(secrets.DeltaIdentity, hex.EncodeToString(master)); err != nil {
			return nil, fmt.Errorf("delta_identity_key=save: %w", err)
		}
		encoded, err = keys.Load(secrets.DeltaIdentity)
	}
	if err != nil {
		return nil, fmt.Errorf("delta_identity_key=unavailable: %w", err)
	}
	master, err := hex.DecodeString(encoded)
	if err != nil {
		return nil, errors.New("delta_identity_key=invalid")
	}
	return master, nil
}

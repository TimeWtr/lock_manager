package hash

import (
	"hash/fnv"
)

func GetShardIndex(key string, shardCount int) (int, error) {
	hash := fnv.New32a()
	_, err := hash.Write([]byte(key))
	if err != nil {
		return 0, err
	}

	return int(hash.Sum32() % uint32(shardCount)), nil
}

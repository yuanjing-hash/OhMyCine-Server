//go:build !linux

package updater

func initializedDatabaseIdentity(_ string, current string) (string, error) {
	return current, nil
}

func matchesRemountedDatabase(_, _, _, _ string) bool {
	return false
}

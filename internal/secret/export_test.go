package secret

// SetLink replaces the link(2) call File.Write makes until restore runs.
func SetLink(f func(oldname, newname string) error) (restore func()) {
	old := link
	link = f
	return func() { link = old }
}

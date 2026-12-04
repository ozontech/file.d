package substitution

type ReplaceAllFilter struct {
	f *ReplaceFilter
}

func (f *ReplaceAllFilter) Apply(src []byte, dst []byte) []byte {
	return f.f.Apply(src, dst)
}

func (f *ReplaceAllFilter) setBuffer(buf []byte) {}

func (f *ReplaceAllFilter) compareArgs(args []any) error {
	return compareReplaceArgs(f.f, args, true)
}

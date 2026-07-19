package calculator

type Values struct {
	// Starting `capital` letters are for public, `lowercase` are for private.
	Value1      int
	Value2      int
	DoOperation bool

	// Private value
	iAmPrivate bool
}

func (v Values) Add() int {
	return v.Value1 + v.Value2
}

func (v Values) Subtract() int {
	return v.Value1 - v.Value2
}

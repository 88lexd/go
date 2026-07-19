package calculator

type Values struct {
	// Starting `capital` letters are for public, `lowercase` are for private.
	Value1      int
	Value2      int
	DoOperation bool

	// Private value
	iAmPrivate bool
}

// See this like a method in a class.. I need an object
// created from struct first
func (v Values) Add() int {
	return v.Value1 + v.Value2
}

// A function not required `struct` as the caller type
// Think of this like a normal function in a module
func AddThis(v1 int, v2 int) int {
	return v1 + v2
}

func (v Values) Subtract() int {
	return v.Value1 - v.Value2
}

package main // The entry point needs to be called `main.go` and package name must be main

import (
	"fmt"

	"github.com/88lexd/go/learning-packages/v2/calculator"
)

// The entry-point function needs to be called main
func main() {
	fmt.Println("Hello World")

	// Manually define the `type` as `calculator.Values`
	var calc calculator.Values = calculator.Values{
		Value1: 10,
		Value2: 50,
	}

	// A shorthand form for the same thing above
	// Also assume var type
	// calc := calculator.Values{
	// 	Value1: 10,
	// 	Value2: 50,
	// }

	fmt.Printf("Adding Struct %d with %d\n", calc.Value1, calc.Value2)
	fmt.Println(calc.Add())

	// Show to save result into a variable
	fmt.Println("Adding a 1+2 by directly calling fuction")
	var int = calculator.AddThis(1, 2)
	fmt.Println(int)
}

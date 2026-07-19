package main

import (
	"fmt"

	"github.com/88lexd/go/learning-go-modules/calculator/v2"
)

func main() {
	fmt.Println("Hello World")

	var calc calculator.Values = calculator.Values{
		Value1: 10,
		Value2: 20,
	}

	// Shorthand method, but wanted to show full struct to learn in the above
	// calc := calculator.Values{
	// 	Value1: 10,
	// 	Value2: 20,
	// }

	fmt.Printf("Adding %d with %d\n", calc.Value1, calc.Value2)
	fmt.Println(calc.Add())
}

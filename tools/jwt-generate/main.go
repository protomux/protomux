package main

import (
	"fmt"

	jwt "github.com/golang-jwt/jwt/v5"
)

func main() {
	s, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub":  "tester",
		"role": "admin",
		"exp":  4102444800, // 01 Jan 2100
	}).SignedString([]byte("dev-secret-change"))
	fmt.Println(s)
}

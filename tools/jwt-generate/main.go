package main

import (
	"fmt"

	jwt "github.com/golang-jwt/jwt/v5"
)

func main() {
	s, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"sub": "tester"}).SignedString([]byte("devsecret"))
	fmt.Println(s)
}

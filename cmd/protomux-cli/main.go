package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

var version = "0.2.0"

func usage() {
	fmt.Fprintf(os.Stderr, `protomux-cli %s
Usage:
	protomux-cli generate [--proto-dir=proto] [--out-dir=server/gen/go] [--ts-out=client/gen]
	protomux-cli new service <Name> [--proto-dir=proto] [--out-dir=server/gen/go]
	protomux-cli version
`, version)
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}
	switch os.Args[1] {
	case "version":
		fmt.Println(version)
	case "generate":
		fs := flag.NewFlagSet("generate", flag.ExitOnError)
		protoDir := fs.String("proto-dir", "proto", "proto source directory")
		outDir := fs.String("out-dir", "server/gen/go", "generated go output directory")
		tsOut := fs.String("ts-out", "", "optional TS output directory (enables TS generation via protoc-gen-ts or protoc-gen-es)")
		tsPlugin := fs.String("ts-plugin", "protoc-gen-es", "typescript plugin binary name (protoc-gen-es or protoc-gen-ts)")
		fs.Parse(os.Args[2:])
		if err := runGenerate(*protoDir, *outDir, *tsOut, *tsPlugin); err != nil {
			log.Fatal(err)
		}
	case "new":
		if len(os.Args) < 3 {
			fmt.Println("usage: protomux-cli new service <Name> [--proto-dir=proto] [--out-dir=server/gen/go]")
			os.Exit(1)
		}
		if os.Args[2] != "service" {
			fmt.Println("usage: protomux-cli new service <Name>")
			os.Exit(1)
		}
		fs := flag.NewFlagSet("new service", flag.ExitOnError)
		protoDir := fs.String("proto-dir", "proto", "proto source directory")
		outDir := fs.String("out-dir", "server/gen/go", "generated go output directory")
		// service name is third arg before flags
		svcName := os.Args[3]
		// parse flags after the service name
		fs.Parse(os.Args[4:])
		if err := scaffoldService(*protoDir, *outDir, svcName); err != nil {
			log.Fatal(err)
		}
	default:
		usage()
		os.Exit(1)
	}
}

func runGenerate(protoDir, outDir, tsOut, tsPlugin string) error {
	if err := os.MkdirAll(outDir, 0755); err != nil {
		return err
	}
	var protoFiles []string
	err := filepath.Walk(protoDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		if strings.HasSuffix(info.Name(), ".proto") {
			protoFiles = append(protoFiles, path)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(protoFiles) == 0 {
		return fmt.Errorf("no .proto files under %s", protoDir)
	}

	if _, err := exec.LookPath("protoc"); err != nil {
		return fmt.Errorf("protoc not found in PATH")
	}
	if _, err := exec.LookPath("protoc-gen-go"); err != nil {
		return fmt.Errorf("protoc-gen-go not found in PATH")
	}
	if _, err := exec.LookPath("protoc-gen-go-grpc"); err != nil {
		return fmt.Errorf("protoc-gen-go-grpc not found in PATH")
	}

	args := []string{
		"--go_out=paths=source_relative:" + outDir,
		"--go-grpc_out=paths=source_relative:" + outDir,
	}

	// optional TS/ES generation
	if tsOut != "" {
		if err := os.MkdirAll(tsOut, 0755); err != nil {
			return err
		}
		if _, err := exec.LookPath(tsPlugin); err != nil {
			return fmt.Errorf("%s not found in PATH", tsPlugin)
		}
		// assume plugin respects --ts_out or --es_out; support common names
		if tsPlugin == "protoc-gen-es" {
			args = append(args, "--es_out="+tsOut)
		} else {
			args = append(args, "--ts_out="+tsOut)
		}
	}

	// include protoDir as import path
	args = append(args, "-I", protoDir)
	args = append(args, protoFiles...)

	cmd := exec.Command("protoc", args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func scaffoldService(protoDir, outDir, raw string) error {
	if protoDir == "" {
		protoDir = "proto"
	}
	svcName := sanitizeServiceName(raw)
	pkg := fmt.Sprintf("examples.%s", strings.ToLower(svcName))
	modulePath := findModulePath()
	if modulePath == "" {
		modulePath = "local/module"
	}
	pkgPath := strings.ReplaceAll(pkg, ".", "/")
	suffix := strings.ToLower(svcName) + "pb"
	goPkg := fmt.Sprintf("%s/%s/%s;%s", modulePath, outDir, pkgPath, suffix)
	dir := filepath.Join(protoDir, pkgPath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	file := filepath.Join(dir, fmt.Sprintf("%s_service.proto", strings.ToLower(svcName)))
	if _, err := os.Stat(file); err == nil {
		return fmt.Errorf("file exists: %s", file)
	}
	content := fmt.Sprintf(`syntax = "proto3";
package %s;
option go_package = "%s";

service %sService {
	rpc Ping (PingRequest) returns (PingResponse);
}

message PingRequest { string id = 1; }
message PingResponse { string id = 1; string message = 2; int64 generated_unix = 3; }
`, pkg, goPkg, svcName)
	if err := os.WriteFile(file, []byte(content), 0644); err != nil {
		return err
	}
	fmt.Println("created", file)
	return nil
}

func findModulePath() string {
	dir, _ := os.Getwd()
	for i := 0; i < 12 && dir != "/"; i++ {
		gm := filepath.Join(dir, "go.mod")
		b, err := os.ReadFile(gm)
		if err == nil {
			scanner := bufio.NewScanner(strings.NewReader(string(b)))
			for scanner.Scan() {
				ln := strings.TrimSpace(scanner.Text())
				if strings.HasPrefix(ln, "module ") {
					return strings.TrimSpace(strings.TrimPrefix(ln, "module "))
				}
			}
		}
		dir = filepath.Dir(dir)
	}
	return ""
}

func sanitizeServiceName(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "Example"
	}
	repl := strings.NewReplacer("-", "_", "__", "_")
	s = repl.Replace(s)
	parts := strings.Split(s, "_")
	var b strings.Builder
	for _, p := range parts {
		if p == "" {
			continue
		}
		b.WriteString(strings.ToUpper(p[:1]))
		if len(p) > 1 {
			b.WriteString(strings.ToLower(p[1:]))
		}
	}
	out := b.String()
	if out == "" {
		return "Example"
	}
	return out
}

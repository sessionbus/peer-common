// SPDX-License-Identifier: MIT

package modelcatalog

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestCatalogNativeProcess(t *testing.T) {
	if len(os.Args) < 3 || os.Args[len(os.Args)-2] != "--" {
		return
	}
	switch os.Args[len(os.Args)-1] {
	case "control":
		decoder := json.NewDecoder(os.Stdin)
		encoder := json.NewEncoder(os.Stdout)
		for {
			var frame struct {
				ID      string `json:"request_id"`
				Type    string
				Request struct{ Subtype string }
			}
			if err := decoder.Decode(&frame); err != nil {
				os.Exit(0)
			}
			if frame.Type != "control_request" {
				os.Exit(2)
			}
			_ = encoder.Encode(map[string]any{
				"type": "control_response", "response": map[string]any{
					"request_id": frame.ID, "subtype": "success",
					"response": map[string]string{"subtype": frame.Request.Subtype},
				},
			})
		}
	case "stdout-limit":
		_, _ = fmt.Print(strings.Repeat("x", OutputLimit))
	case "stderr-limit":
		_, _ = fmt.Fprint(os.Stderr, strings.Repeat("x", OutputLimit))
		fmt.Println("catalog")
	case "stdout-overflow":
		_, _ = fmt.Print(strings.Repeat("x", OutputLimit+1))
		fallthrough
	case "hold":
		for {
			time.Sleep(time.Second)
		}
	case "stderr-overflow":
		_, _ = fmt.Fprint(os.Stderr, strings.Repeat("x", OutputLimit+1))
		for {
			time.Sleep(time.Second)
		}
	case "env":
		if os.Getenv("SESSIONBUS_LAUNCH_TOKEN") != "" {
			os.Exit(3)
		}
		fmt.Println("local-only")
	}
	os.Exit(0)
}

func TestCatalogProbeBounds(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	prefix := []string{"-test.run=^TestCatalogNativeProcess$", "--"}
	query := func(ctx context.Context, mode string) *exec.Cmd {
		return Command(ctx, exe, append(prefix, mode)...)
	}
	t.Setenv("SESSIONBUS_LAUNCH_TOKEN", "test-token")
	out, err := Output(query(ctx, "env"))
	if err != nil || string(out) != "local-only\n" {
		t.Fatalf("bound environment: %q, %v", out, err)
	}
	result, err := Control(ctx, query(ctx, "control"), "initialize", "get_available_models")
	if err != nil || string(result) != `{"subtype":"get_available_models"}` {
		t.Fatalf("native control result %s, %v", result, err)
	}
	deadline, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	started := time.Now()
	if out, err := Control(deadline, query(deadline, "hold"), "initialize"); err == nil || out != nil {
		t.Fatalf("timed-out native control returned %s, %v", out, err)
	}
	if elapsed := time.Since(started); elapsed >= 2*time.Second {
		t.Fatalf("native control did not return promptly after timeout: %s", elapsed)
	}
}

func TestCatalogOutputLimit(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		stream string
		want   string
	}{
		{"stdout", strings.Repeat("x", OutputLimit)},
		{"stderr", "catalog\n"},
	} {
		t.Run(tc.stream+"/exact", func(t *testing.T) {
			cmd := Command(t.Context(), exe, "-test.run=^TestCatalogNativeProcess$", "--", tc.stream+"-limit")
			out, err := Output(cmd)
			if err != nil || string(out) != tc.want {
				t.Fatalf("exact-limit probe returned %d bytes, %v", len(out), err)
			}
		})
		t.Run(tc.stream+"/overflow", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := Command(ctx, exe, "-test.run=^TestCatalogNativeProcess$", "--", tc.stream+"-overflow")
			out, err := Output(cmd)
			if err == nil || err.Error() != "native model catalog command failed" || out != nil {
				t.Fatalf("overflow returned %d bytes, %v", len(out), err)
			}
			if ctx.Err() != nil {
				t.Fatal("overflow waited for the external timeout")
			}
			if cmd.ProcessState == nil || cmd.ProcessState.Success() {
				t.Fatalf("overflowing process was not reaped with failure: %v", cmd.ProcessState)
			}
		})
	}
}

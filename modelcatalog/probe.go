// SPDX-License-Identifier: MIT

// Package modelcatalog runs bounded, read-only native model catalog queries.
package modelcatalog

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"
)

const OutputLimit = 1 << 20

const pipeWaitDelay = time.Second

// Command inherits the service's native configuration without its bus binding.
func Command(ctx context.Context, path string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Env = slices.DeleteFunc(os.Environ(), func(entry string) bool {
		return strings.HasPrefix(entry, "SESSIONBUS_")
	})
	cmd.WaitDelay = pipeWaitDelay
	return cmd
}

type limitedOutput struct {
	buffer   bytes.Buffer
	overflow func()
}

func (b *limitedOutput) Write(p []byte) (int, error) {
	if len(p) > OutputLimit-b.buffer.Len() {
		b.overflow()
		return 0, errors.New("native model catalog output limit exceeded")
	}
	return b.buffer.Write(p)
}

// Output collects a utility's complete output. It does not expose errors or
// diagnostics from native stdout/stderr as Sessionbus result data.
func Output(cmd *exec.Cmd) ([]byte, error) {
	if cmd.WaitDelay == 0 {
		cmd.WaitDelay = pipeWaitDelay
	}
	// A copier error alone leaves Run waiting for a child that stays alive.
	stop := func() { _ = cmd.Process.Kill() }
	stdout, stderr := limitedOutput{overflow: stop}, limitedOutput{overflow: stop}
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return nil, errors.New("native model catalog command failed")
	}
	if stdout.buffer.Len() == 0 && stderr.buffer.Len() != 0 {
		return nil, errors.New("native model catalog returned only diagnostics")
	}
	return stdout.buffer.Bytes(), nil
}

// Control reads Claude/Qwen stream-json control responses. It sends only the
// specified control requests, in order, and never a user message.
func Control(ctx context.Context, cmd *exec.Cmd, subtypes ...string) (json.RawMessage, error) {
	input, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	defer input.Close()
	output, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	defer output.Close()
	stop := context.AfterFunc(ctx, func() {
		_ = input.Close()
		_ = output.Close()
	})
	defer stop()
	if err = cmd.Start(); err != nil {
		return nil, err
	}
	// The catalog ends the probe. No native session needs a shutdown command.
	defer func() {
		_ = input.Close()
		drained := make(chan struct{})
		go func() {
			_, _ = io.Copy(io.Discard, output)
			close(drained)
		}()
		done := make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(done)
		}()
		WaitAfterEOF(done, func() { _ = cmd.Process.Kill() })
		_ = output.Close()
		<-drained
	}()
	scanner := bufio.NewScanner(io.LimitReader(output, OutputLimit))
	scanner.Buffer(make([]byte, 4096), OutputLimit)
	writer := json.NewEncoder(input)
	var response json.RawMessage
	for i, subtype := range subtypes {
		id := strconv.Itoa(i + 1)
		request := map[string]any{
			"type": "control_request", "request_id": id,
			"request": map[string]string{"subtype": subtype},
		}
		if err = writer.Encode(request); err != nil {
			return nil, errors.New("native catalog request failed")
		}
		response, err = readControl(scanner, id)
		if err != nil {
			return nil, err
		}
	}
	return response, ctx.Err()
}

func readControl(scanner *bufio.Scanner, id string) (json.RawMessage, error) {
	for scanner.Scan() {
		var frame struct {
			Type     string `json:"type"`
			Response struct {
				ID      string          `json:"request_id"`
				Subtype string          `json:"subtype"`
				Value   json.RawMessage `json:"response"`
			} `json:"response"`
		}
		if json.Unmarshal(scanner.Bytes(), &frame) != nil {
			return nil, errors.New("malformed native catalog response")
		}
		if frame.Type == "control_request" {
			return nil, errors.New("unexpected native catalog callback")
		}
		if frame.Type != "control_response" || frame.Response.ID != id {
			continue
		}
		if frame.Response.Subtype != "success" || len(frame.Response.Value) == 0 {
			return nil, errors.New("native catalog request refused")
		}
		return frame.Response.Value, nil
	}
	return nil, errors.New("native catalog response unavailable")
}

// WaitAfterEOF gives a native control process time to clean up after stdin
// closes. The daemon owns the surrounding worker process group as a backstop.
func WaitAfterEOF(done <-chan struct{}, kill func()) {
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		kill()
		<-done
	}
}

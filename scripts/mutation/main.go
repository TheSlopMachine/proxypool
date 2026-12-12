package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
)

const gremlinsPackage = "github.com/go-gremlins/gremlins/cmd/gremlins@v0.8.0"

var defaultMutationPackages = []string{"."}

func main() {
	repositoryRoot, err := findRepositoryRoot()
	if err != nil {
		failf("%v", err)
	}

	explicitPackages := strings.Fields(os.Getenv("MUTATION_PACKAGES"))
	var packages []string
	if diffReference := strings.TrimSpace(os.Getenv("MUTATION_DIFF")); diffReference != "" {
		changed, err := resolveDiffPackages(repositoryRoot, diffReference, explicitPackages)
		if err != nil {
			failf("resolve diff packages: %v", err)
		}
		if len(changed) == 0 {
			fmt.Printf("[OK] mutation-test skipped: no mutatable Go files changed since %s\n", diffReference)
			return
		}
		packages = changed
	} else if len(explicitPackages) > 0 {
		packages = explicitPackages
	} else {
		packages = append([]string(nil), defaultMutationPackages...)
	}

	arguments := buildArguments(packages)
	fmt.Printf("[>] Running mutation tests (%s)...\n", strings.Join(packages, " "))

	binary, prefix := resolveGremlinsCommand()
	command := exec.Command(binary, append(prefix, arguments...)...)
	command.Dir = repositoryRoot
	command.Env = environmentWithoutGowork()
	command.Stdout = os.Stdout
	command.Stderr = os.Stderr
	if err := command.Run(); err != nil {
		failf("mutation-test: %v", err)
	}
	fmt.Println("[OK] mutation-test passed")
}

func findRepositoryRoot() (string, error) {
	workingDirectory, err := os.Getwd()
	if err != nil {
		return "", err
	}
	candidate := workingDirectory
	for range 8 {
		if _, err := os.Stat(filepath.Join(candidate, "go.mod")); err == nil {
			if _, err := os.Stat(filepath.Join(candidate, ".gremlins.yaml")); err == nil {
				return candidate, nil
			}
		}
		parent := filepath.Dir(candidate)
		if parent == candidate {
			break
		}
		candidate = parent
	}
	return "", errors.New("repository root with go.mod and .gremlins.yaml not found")
}

func environmentWithoutGowork() []string {
	environment := os.Environ()
	filtered := make([]string, 0, len(environment))
	for _, entry := range environment {
		if strings.HasPrefix(entry, "GOWORK=") {
			continue
		}
		filtered = append(filtered, entry)
	}
	return filtered
}

func resolveGremlinsCommand() (string, []string) {
	if path, err := exec.LookPath("gremlins"); err == nil {
		return path, nil
	}
	return "go", []string{"run", gremlinsPackage}
}

func resolveDiffPackages(repositoryRoot, diffReference string, explicitPackages []string) ([]string, error) {
	command := exec.Command("git", "diff", "--name-only", "--diff-filter=ACMR", diffReference, "--", "*.go")
	command.Dir = repositoryRoot
	output, err := command.Output()
	if err != nil {
		return nil, fmt.Errorf("git diff %s: %w", diffReference, err)
	}
	var existing []string
	for _, line := range strings.Split(string(output), "\n") {
		relative := filepath.ToSlash(strings.TrimSpace(line))
		if relative == "" {
			continue
		}
		if _, err := os.Stat(filepath.Join(repositoryRoot, filepath.FromSlash(relative))); err != nil {
			continue
		}
		existing = append(existing, relative)
	}
	return filterDiffFilesToPackages(existing, explicitPackages), nil
}

func filterDiffFilesToPackages(files []string, explicitPackages []string) []string {
	seen := make(map[string]struct{})
	for _, raw := range files {
		path := filepath.ToSlash(strings.TrimSpace(raw))
		if path == "" || isExcludedMutationFile(path) {
			continue
		}
		directory := filepath.ToSlash(filepath.Dir(path))
		packagePath := "."
		if directory != "." && directory != "" {
			packagePath = "./" + strings.TrimPrefix(directory, "./")
		}
		if len(explicitPackages) > 0 && !packageMatchesExplicit(packagePath, explicitPackages) {
			continue
		}
		seen[packagePath] = struct{}{}
	}
	packages := make([]string, 0, len(seen))
	for packagePath := range seen {
		packages = append(packages, packagePath)
	}
	sort.Strings(packages)
	return packages
}

func isExcludedMutationFile(path string) bool {
	if strings.HasSuffix(path, "_test.go") || path == "publish.go" {
		return true
	}
	for _, prefix := range []string{"cmd/", "scripts/"} {
		if strings.HasPrefix(path, prefix) {
			return true
		}
	}
	return false
}

func packageMatchesExplicit(packagePath string, explicitPackages []string) bool {
	for _, rawCandidate := range explicitPackages {
		candidate := strings.TrimSpace(rawCandidate)
		if candidate == "" {
			continue
		}
		if candidate != "./..." && candidate != "..." {
			candidate = strings.TrimSuffix(candidate, "/")
			if candidate == "" || candidate == "." {
				candidate = "."
			}
		}
		if candidate == "./..." || candidate == "..." || candidate == packagePath {
			return true
		}
		if strings.HasSuffix(candidate, "/...") {
			prefix := strings.TrimSuffix(candidate, "/...")
			if packagePath == prefix || strings.HasPrefix(packagePath, prefix+"/") {
				return true
			}
		}
	}
	return false
}

func buildArguments(packages []string) []string {
	arguments := []string{"unleash"}
	if diffReference := strings.TrimSpace(os.Getenv("MUTATION_DIFF")); diffReference != "" {
		arguments = append(arguments, "--diff", diffReference)
	}
	if isTruthy(os.Getenv("MUTATION_DRY_RUN")) {
		arguments = append(arguments, "--dry-run")
	}
	if isTruthy(os.Getenv("MUTATION_TEST_SELECTION")) {
		arguments = append(arguments, "--test-selection")
	}
	if threshold := strings.TrimSpace(os.Getenv("MUTATION_THRESHOLD")); threshold != "" {
		arguments = append(arguments, "--threshold-efficacy", threshold)
	}
	if statuses := strings.TrimSpace(os.Getenv("MUTATION_STATUSES")); statuses != "" {
		arguments = append(arguments, "--output-statuses", statuses)
	}
	if diffStatuses := strings.TrimSpace(os.Getenv("MUTATION_DIFF_STATUSES")); diffStatuses != "" {
		arguments = append(arguments, "--output-diff-statuses", diffStatuses)
	}
	if mutant := strings.TrimSpace(os.Getenv("MUTATION_MUTANT")); mutant != "" {
		arguments = append(arguments, "--mutant", mutant)
	}
	if output := strings.TrimSpace(os.Getenv("MUTATION_OUTPUT")); output != "" {
		arguments = append(arguments, "--output", output)
	}
	arguments = append(arguments, packages...)
	return arguments
}

func isTruthy(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}

func failf(format string, arguments ...any) {
	fmt.Fprintf(os.Stderr, "[FAIL] "+format+"\n", arguments...)
	os.Exit(1)
}

package main

import (
	"reflect"
	"testing"
)

func TestBuildArgumentsDefaults(t *testing.T) {
	for _, key := range []string{
		"MUTATION_PACKAGES", "MUTATION_DIFF", "MUTATION_DRY_RUN", "MUTATION_TEST_SELECTION",
		"MUTATION_THRESHOLD", "MUTATION_STATUSES", "MUTATION_DIFF_STATUSES", "MUTATION_MUTANT", "MUTATION_OUTPUT",
	} {
		t.Setenv(key, "")
	}
	arguments := buildArguments(defaultMutationPackages)
	want := []string{"unleash", "."}
	if !reflect.DeepEqual(arguments, want) {
		t.Fatalf("arguments = %v, want %v", arguments, want)
	}
}

func TestBuildArgumentsFlagsAndScopedPackages(t *testing.T) {
	t.Setenv("MUTATION_DIFF", "HEAD~1")
	t.Setenv("MUTATION_DRY_RUN", "true")
	t.Setenv("MUTATION_TEST_SELECTION", "1")
	t.Setenv("MUTATION_THRESHOLD", "80")
	t.Setenv("MUTATION_STATUSES", "l")
	t.Setenv("MUTATION_DIFF_STATUSES", "l")
	t.Setenv("MUTATION_MUTANT", "deadbeef")
	t.Setenv("MUTATION_OUTPUT", "report.json")

	arguments := buildArguments([]string{"."})
	want := []string{
		"unleash",
		"--diff", "HEAD~1",
		"--dry-run",
		"--test-selection",
		"--threshold-efficacy", "80",
		"--output-statuses", "l",
		"--output-diff-statuses", "l",
		"--mutant", "deadbeef",
		"--output", "report.json",
		".",
	}
	if !reflect.DeepEqual(arguments, want) {
		t.Fatalf("arguments = %v, want %v", arguments, want)
	}
}

func TestFilterDiffFilesToPackagesSkipsNonMutatableFiles(t *testing.T) {
	files := []string{
		"router_test.go",
		"publish.go",
		"cmd/proxy_lab/main.go",
		"cmd/proxypoold/main.go",
		"scripts/mutation/main.go",
	}
	if got := filterDiffFilesToPackages(files, nil); len(got) != 0 {
		t.Fatalf("expected empty package list, got %v", got)
	}
}

func TestFilterDiffFilesToPackagesSelectsChangedRootPackage(t *testing.T) {
	files := []string{
		"router.go",
		"pool.go",
		"pool_scheduler_test.go",
		"cmd/proxypoold/main.go",
	}
	got := filterDiffFilesToPackages(files, nil)
	want := []string{"."}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("packages = %v, want %v", got, want)
	}
}

func TestFilterDiffFilesToPackagesIntersectsExplicitPackages(t *testing.T) {
	files := []string{"router.go"}
	if got := filterDiffFilesToPackages(files, []string{"./other"}); len(got) != 0 {
		t.Fatalf("expected empty intersection, got %v", got)
	}
	for _, explicit := range [][]string{{"."}, {"./"}, {"./..."}} {
		got := filterDiffFilesToPackages(files, explicit)
		want := []string{"."}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("explicit %v -> packages = %v, want %v", explicit, got, want)
		}
	}
}

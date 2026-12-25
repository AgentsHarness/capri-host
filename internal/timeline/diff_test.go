package timeline

import (
	"fmt"
	"strings"
	"testing"
)

func TestDiffCountsLargeFilePartialEdit(t *testing.T) {
	var oldLines, newLines []string
	for i := 1; i <= 1600; i++ {
		line := fmt.Sprintf("line %04d", i)
		oldLines = append(oldLines, line)
		switch i {
		case 42:
			newLines = append(newLines, "line 0042 modified", "line 0042 extra")
		case 1200:
			// deleted line 1200
		default:
			newLines = append(newLines, line)
		}
	}
	oldText := strings.Join(oldLines, "\n") + "\n"
	newText := strings.Join(newLines, "\n") + "\n"

	ins, del := DiffCounts(oldText, newText)
	if ins != 2 || del != 2 {
		t.Fatalf("DiffCounts = (+%d/-%d), want (+2/-2)", ins, del)
	}

	patch, pins, pdel := UnifiedPatch("/src/big.ts", oldText, newText, 3)
	if pins != 2 || pdel != 2 {
		t.Fatalf("UnifiedPatch counts = (+%d/-%d), want (+2/-2)", pins, pdel)
	}
	if !strings.Contains(patch, "--- /src/big.ts\n+++ /src/big.ts\n") {
		t.Fatalf("missing file headers:\n%s", patch)
	}
	if strings.Count(patch, "@@ ") != 2 {
		t.Fatalf("expected 2 separate hunks, got:\n%s", patch)
	}
	if strings.Count(patch, "\n") > 30 {
		t.Fatalf("expected compact context hunks, got %d lines:\n%s", strings.Count(patch, "\n"), patch)
	}
	if !strings.Contains(patch, "-line 0042\n+line 0042 modified\n+line 0042 extra\n") ||
		!strings.Contains(patch, "-line 1200\n") {
		t.Fatalf("unexpected hunk content:\n%s", patch)
	}
}

func TestUnifiedPatchCreateDeleteAndIdentical(t *testing.T) {
	p, ins, del := UnifiedPatch("/src/new.go", "", "a\nb\nc\n", 3)
	if ins != 3 || del != 0 || !strings.HasPrefix(p, "--- /dev/null\n+++ /src/new.go\n@@ -0,0 +1,3 @@\n+a\n+b\n+c\n") {
		t.Fatalf("create patch = (%q, %d, %d)", p, ins, del)
	}
	p, ins, del = UnifiedPatch("/src/old.go", "x\ny\n", "", 3)
	if ins != 0 || del != 2 || !strings.HasPrefix(p, "--- /src/old.go\n+++ /dev/null\n@@ -1,2 +0,0 @@\n-x\n-y\n") {
		t.Fatalf("delete patch = (%q, %d, %d)", p, ins, del)
	}
	p, ins, del = UnifiedPatch("/src/same.go", "same\n", "same\n", 3)
	if p != "" || ins != 0 || del != 0 {
		t.Fatalf("identical patch = (%q, %d, %d)", p, ins, del)
	}
}

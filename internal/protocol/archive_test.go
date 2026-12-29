package protocol

import "testing"

func TestWindowsPathNormalization(t *testing.T) {
	stripCases := []struct {
		in, want string
	}{
		{`\\?\D:\aiwork`, `D:\aiwork`},
		{`\\?\UNC\server\share\dir`, `\\server\share\dir`},
		{`//?/C:/Users/d/repo`, `C:/Users/d/repo`},
		{`//?/UNC/server/share/dir`, `//server/share/dir`},
		{`D:\aiwork`, `D:\aiwork`},
		{`/Users/benin/ccwork`, `/Users/benin/ccwork`},
	}
	for _, tc := range stripCases {
		if got := StripWindowsVerbatim(tc.in); got != tc.want {
			t.Errorf("StripWindowsVerbatim(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	normCases := []struct {
		in, want string
	}{
		{`\\?\d:\aiwork\`, `D:\aiwork`},
		{`d:/aiwork/`, `D:\aiwork`},
		{`d:\`, `D:\`},
		{`d:`, `D:\`},
		{`\\?\UNC\srv\share\a\..\b\`, `\\srv\share\b`},
	}
	for _, tc := range normCases {
		if got := NormalizeWindowsPath(tc.in); got != tc.want {
			t.Errorf("NormalizeWindowsPath(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	variants := []string{
		`D:\Program\aipaste`,
		`d:\program\aipaste\`,
		`\\?\D:\Program\aipaste`,
		`\\?\d:/program/aipaste/`,
	}
	first := WorkspaceKey(variants[0])
	for _, v := range variants[1:] {
		if got := WorkspaceKey(v); got != first {
			t.Errorf("WorkspaceKey(%q) = %q, want %q", v, got, first)
		}
	}
}

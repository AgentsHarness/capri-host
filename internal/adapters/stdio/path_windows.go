package stdio

import (
	"context"
	"strings"

	"golang.org/x/sys/windows/registry"
)

func systemPath(context.Context) string {
	var paths []string
	for _, source := range []struct {
		root registry.Key
		key  string
	}{
		{registry.LOCAL_MACHINE, "SYSTEM\\CurrentControlSet\\Control\\Session Manager\\Environment"},
		{registry.CURRENT_USER, "Environment"},
	} {
		key, err := registry.OpenKey(source.root, source.key, registry.QUERY_VALUE)
		if err != nil {
			continue
		}
		path, kind, err := key.GetStringValue("Path")
		key.Close()
		if err == nil && kind == registry.EXPAND_SZ {
			path, err = registry.ExpandString(path)
		}
		if err == nil && path != "" {
			paths = append(paths, path)
		}
	}
	return strings.Join(paths, ";")
}

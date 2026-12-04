package reader

import "regexp"

var list = regexp.MustCompile(`(?m)^pub const SOURCE_READ: &\[&str\] = &\[([^]]+)\];`)

package pulse

import (
	"reflect"
	"strconv"
	"strings"

	coreerrors "github.com/Luo-root/pulse/core/errors"
)

const (
	originalPath = "github.com/Luo-root/pulse"
	flowPath     = originalPath + "/core/flow"
	faultPath    = originalPath + "/core/errors"
)

var (
	enginePackage = reflect.TypeFor[Site]().PkgPath()
	faultPackage  = reflect.TypeFor[coreerrors.SkipError]().PkgPath()
)

// keyTypeTag 复用 Go 的类型拼写。具名类型按定义包判断，泛型实参由
// Go 写成完整路径。旧图使用移包前的根路径，当前图沿用已经落盘的分包路径。
func keyTypeTag(typ reflect.Type, original bool) string {
	if typ == nil {
		return ""
	}
	text := typ.String()
	if !strings.Contains(text, ".") {
		return text
	}
	if typ.Name() != "" {
		switch typ.PkgPath() {
		case enginePackage:
			text = "pulse." + typ.Name()
		case faultPackage:
			if original {
				return "pulse." + typ.Name()
			}
			return "errors." + typ.Name()
		}
		return typeArguments(text, original)
	}
	// 按反射顺序只替换类型位置，保留业务字段、同名外部包及结构体标签。
	var out strings.Builder
	appendType := func(child reflect.Type) {
		before, after, found := strings.Cut(text, child.String())
		if found {
			out.WriteString(before)
			out.WriteString(keyTypeTag(child, original))
			text = after
		}
	}
	switch typ.Kind() {
	case reflect.Map:
		appendType(typ.Key())
		appendType(typ.Elem())
	case reflect.Pointer, reflect.Array, reflect.Slice, reflect.Chan:
		appendType(typ.Elem())
	case reflect.Struct:
		for field := range typ.Fields() {
			appendType(field.Type)
			if field.Tag != "" {
				tag := strconv.Quote(string(field.Tag))
				before, after, found := strings.Cut(text, tag)
				if found {
					out.WriteString(before)
					out.WriteString(tag)
					text = after
				}
			}
		}
	case reflect.Func:
		for param := range typ.Ins() {
			appendType(param)
		}
		for result := range typ.Outs() {
			appendType(result)
		}
	}
	if out.Len() == 0 {
		return text
	}
	return out.String() + text
}

func typeArguments(text string, original bool) string {
	if !strings.Contains(text, "[") || !strings.Contains(text, "/") {
		return text
	}
	var out strings.Builder
	for len(text) != 0 {
		end := strings.IndexAny(text, "[] ,()*{};\t\"")
		if end < 0 {
			out.WriteString(text)
			break
		}
		token := text[:end]
		if name, ok := strings.CutPrefix(token, enginePackage+"."); ok {
			if original {
				token = originalPath + "." + name
			} else {
				token = flowPath + "." + name
			}
		} else if name, ok := strings.CutPrefix(token, faultPackage+"."); ok {
			if original {
				token = originalPath + "." + name
			} else {
				token = faultPath + "." + name
			}
		}
		out.WriteString(token)
		if text[end] == '"' {
			if tag, err := strconv.QuotedPrefix(text[end:]); err == nil {
				out.WriteString(tag)
				text = text[end+len(tag):]
				continue
			}
		}
		out.WriteByte(text[end])
		text = text[end+1:]
	}
	return out.String()
}

package policy

import (
	"reflect"
	"testing"
)

func lexAll(s string) []token {
	l := &lexer{s: s}
	var out []token
	for i := 0; i <= len(s)+1; i++ {
		t := l.next()
		out = append(out, t)
		if t.kind == tokEOF {
			return out
		}
	}
	panic("lexer did not reach EOF")
}

func checkTokens(t *testing.T, in string, want []token) {
	t.Helper()
	want = append(want, token{kind: tokEOF})
	if got := lexAll(in); !reflect.DeepEqual(got, want) {
		t.Errorf("lex(%q)\n got %v\nwant %v", in, got, want)
	}
}

func TestLexerVariables(t *testing.T) {
	v := func(s string) token { return token{kind: tokVariable, text: s} }
	tests := []struct {
		in   string
		want []token
	}{
		{"$a('x)", []token{v("$a('x)")}},
		{"$a::b(c d)", []token{{tokInvalid, "$a::b(c"}, {tokWord, "d"}, {tokPunct, ")"}}},
		{"$a::b(c)d", []token{v("$a::b(c)"), {tokWord, "d"}}},
		{"@x", []token{v("@x")}},
		{":x", []token{v(":x")}},
		{"#x", []token{v("#x")}},
		{"?12", []token{v("?12")}},
		{"?", []token{v("?")}},
		{"?1a", []token{v("?1"), {tokWord, "a"}}},
		{"$a$b", []token{v("$a$b")}},
		{"$(", []token{{tokInvalid, "$"}, {tokPunct, "("}}},
		{"$a(x", []token{{tokInvalid, "$a(x"}}},
		{"$a(x\vy)", []token{{tokInvalid, "$a(x"}, {tokInvalid, "\v"}, {tokWord, "y"}, {tokPunct, ")"}}},
		{"$a:b", []token{v("$a"), v(":b")}},
		{":", []token{{tokInvalid, ":"}}},
		{"a$b", []token{{tokWord, "a$b"}}},
	}
	for _, tc := range tests {
		checkTokens(t, tc.in, tc.want)
	}
}

func TestLexerClasses(t *testing.T) {
	w := func(s string) token { return token{kind: tokWord, text: s} }
	p := func(s string) token { return token{kind: tokPunct, text: s} }
	lit := func(s string) token { return token{kind: tokLiteral, text: s} }
	bad := func(s string) token { return token{kind: tokInvalid, text: s} }
	tests := []struct {
		name string
		in   string
		want []token
	}{
		{"whitespace", "a \t\n\f\rb", []token{w("a"), w("b")}},
		{"vertical tab starts no space token", "\va", []token{bad("\v"), w("a")}},
		{"vertical tab continues a space run", "a \vb", []token{w("a"), w("b")}},
		{"vertical tab after a line comment", "--c\n\va", []token{w("a")}},
		{"vertical tab after a block comment", "/**/\va", []token{bad("\v"), w("a")}},
		{"utf8 bom is space", "\xEF\xBB\xBFa", []token{w("a")}},
		{"utf8 bom inside a word", "a\xEF\xBB\xBF", []token{w("a\xEF\xBB\xBF")}},
		{"partial bom is a word", "\xEF\xBBa", []token{w("\xEF\xBBa")}},
		{"nul ends input", "a\x00b", []token{w("a")}},
		{"line comment", "a -- x\nb", []token{w("a"), w("b")}},
		{"line comment to end", "a -- x", []token{w("a")}},
		{"block comment", "a/* x */b", []token{w("a"), w("b")}},
		{"block comment does not nest", "/* /* */a", []token{w("a")}},
		{"block comment unterminated", "a /* x", []token{w("a")}},
		{"slash star at end is not a comment", "a/*", []token{w("a"), p("/"), p("*")}},
		{"block comment star slash overlap", "/*/a", nil},
		{"string", "'it''s'", []token{{tokString, "it's"}}},
		{"string unterminated", "'abc", []token{bad("'abc")}},
		{"double quoted", `"a""b"`, []token{{tokQuoted, `a"b`}}},
		{"backtick", "`a``b`", []token{{tokQuoted, "a`b"}}},
		{"bracket", "[a]]", []token{{tokQuoted, "a"}, bad("]")}},
		{"bracket unterminated", "[a", []token{bad("[a")}},
		{"blob", "x'0aFF'", []token{lit("x'0aFF'")}},
		{"blob upper", "X''", []token{lit("X''")}},
		{"blob then quote", "x'00''a'", []token{lit("x'00'"), {tokString, "a"}}},
		{"blob odd", "x'abc' b", []token{bad("x'abc'"), w("b")}},
		{"blob bad digit", "x'0g'b", []token{bad("x'0g'"), w("b")}},
		{"x word", "xy", []token{w("xy")}},
		{"exponent", "1e+5", []token{lit("1e+5")}},
		{"exponent without digits", "1e+a", []token{bad("1e"), p("+"), w("a")}},
		{"float", "1.5e-3", []token{lit("1.5e-3")}},
		{"hex", "0x1F", []token{lit("0x1F")}},
		{"hex without digits", "0x", []token{bad("0x")}},
		{"leading dot", ".5", []token{lit(".5")}},
		{"dot", "a.b", []token{w("a"), p("."), w("b")}},
		{"digit separator", "1_000", []token{lit("1_000")}},
		{"number then word", "1abc", []token{bad("1abc")}},
		{"identifier with dollar", "a$b$", []token{w("a$b$")}},
		{"utf8 identifier", "\xC3\xA9t\xC3\xA9", []token{w("\xC3\xA9t\xC3\xA9")}},
		{"concat", "a||b", []token{w("a"), p("||"), w("b")}},
		{"bitor", "|a", []token{p("|"), w("a")}},
		{"ne", "<>!=", []token{p("<>"), p("!=")}},
		{"bang", "!a", []token{bad("!"), w("a")}},
		{"arrows", "->->>-", []token{p("->"), p("->>"), p("-")}},
		{"shifts", "<<>>", []token{p("<<"), p(">>")}},
		{"comparisons", "<=>=<>==", []token{p("<="), p(">="), p("<>"), p("==")}},
		{"single", "=();+*%,&~/", []token{p("="), p("("), p(")"), p(";"), p("+"), p("*"), p("%"), p(","), p("&"), p("~"), p("/")}},
		{"illegal", "\\^{}", []token{bad("\\"), bad("^"), bad("{"), bad("}")}},
		{"keyword case", "SeLeCt", []token{w("select")}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) { checkTokens(t, tc.in, tc.want) })
	}
}

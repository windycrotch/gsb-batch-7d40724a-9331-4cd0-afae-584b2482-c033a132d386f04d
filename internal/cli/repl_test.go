package cli

import (
	"reflect"
	"testing"
)

func TestTokenize(t *testing.T) {
	cases := []struct {
		name    string
		line    string
		want    []string
		wantErr bool
	}{
		{"empty", "", nil, false},
		{"simple", "books list", []string{"books", "list"}, false},
		{"double quoted", `books create --title "hello world" --author-id 1`,
			[]string{"books", "create", "--title", "hello world", "--author-id", "1"}, false},
		{"single quoted", `authors create --name 'Frank Herbert'`,
			[]string{"authors", "create", "--name", "Frank Herbert"}, false},
		{"extra whitespace", "  books   list  ", []string{"books", "list"}, false},
		{"unterminated quote", `books create --title "oops`, nil, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tokenize(tc.line)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected an error for %q, got none", tc.line)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tc.line, err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("tokenize(%q) = %#v, want %#v", tc.line, got, tc.want)
			}
		})
	}
}

func TestBuildReplCommandTree_HasExpectedCommands(t *testing.T) {
	root := buildReplCommandTree()
	want := map[string]bool{"login": false, "authors": false, "books": false, "borrowers": false, "loans": false}
	for _, c := range root.Commands() {
		if _, ok := want[c.Name()]; ok {
			want[c.Name()] = true
		}
	}
	for name, found := range want {
		if !found {
			t.Errorf("expected repl command tree to include %q", name)
		}
	}
}

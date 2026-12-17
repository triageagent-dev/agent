// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package winlive

import (
	"regexp"
	"slices"
	"strings"
)

const masked = "***"

var (
	// spacedProfile is a person's folder whose name holds a space, or is
	// followed by more text: where the name ends cannot be told, so nothing
	// of the path is kept.
	spacedProfile = regexp.MustCompile(`(?i)[a-z]:\\(?:users|documents and settings)\\[^\\\s"'<>|]+[ \t][^\\"'<>|\r\n]*(?:\\[^\s"'<>|]*)?`)
	profilePath   = regexp.MustCompile(`(?i)([a-z]:\\(?:users|documents and settings)\\)[^\\\s"'<>|]+`)
	// filePath is any other path; its last part is kept. Only the folders
	// Windows itself names with a space may hold one: past any other space
	// the text could be a sentence that goes on to DOMAIN\name.
	filePath = regexp.MustCompile(`(?i)(?:\\\\\?\\)?(?:[a-z]:|%\w+%|\\device|\\\\[^\\\s"']+)\\(?:(?:program files(?: \(x86\))?|common files|windows nt|microsoft sql server|[^\\/:?"<>|\s]+)\\)*([^\\/:?"<>|\s]*)`)
	// wholeAccount is a value that is DOMAIN\name and nothing else.
	wholeAccount = regexp.MustCompile(`^[\w.\-]+\\[^\\:/]{1,64}$`)
	account      = regexp.MustCompile(`[\w.\-]+\\[\w.$@\-]+`)
	// quotedUser is "user 'name'" in a sentence.
	quotedUser = regexp.MustCompile(`(?i)\b((?:user|account|login)(?:\s*name)?\s*[:=]?\s*)(?:'[^']+'|"[^"]+")`)
	accountSID = regexp.MustCompile(`S-1-(?:5-21|12-1)(?:-\d+)+`)
)

// clean makes one value of an event fit to leave the computer: a path is cut
// to its file name, and account names are masked. people are the names of the
// computer's own accounts, which events also carry bare.
func clean(v string, people *regexp.Regexp) string {
	v = strings.TrimSpace(v)
	v = spacedProfile.ReplaceAllString(v, masked)
	v = profilePath.ReplaceAllString(v, "${1}"+masked)
	v = filePath.ReplaceAllString(v, "$1")
	if wholeAccount.MatchString(v) {
		return masked
	}
	v = account.ReplaceAllString(v, masked)
	v = quotedUser.ReplaceAllString(v, "${1}"+masked)
	v = accountSID.ReplaceAllString(v, masked)
	if people != nil {
		// Twice: neighbouring names share the character between them.
		for range 2 {
			v = people.ReplaceAllString(v, "${1}"+masked+"${2}")
		}
	}
	return v
}

// People matches the given account names as whole words; nil for none. A name
// that is also a watched application is not one: services have profiles too.
func People(names, watched []string) *regexp.Regexp {
	var quoted []string
	for _, n := range names {
		if n = strings.TrimSpace(n); len(n) >= 2 && !slices.Contains(watched, appName(n)) {
			quoted = append(quoted, regexp.QuoteMeta(n))
		}
	}
	if len(quoted) == 0 {
		return nil
	}
	// The longest first, so "ann smith" is not left as "*** smith".
	slices.SortFunc(quoted, func(a, b string) int { return len(b) - len(a) })
	return regexp.MustCompile(`(?i)(^|[^\pL\pN_])(?:` + strings.Join(quoted, "|") + `)([^\pL\pN_]|$)`)
}

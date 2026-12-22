package miracledb

import (
	"strings"
	"unicode"
)

// Fail-closed lexical guard for SQL run through a managed transaction
// (WithTransaction). The SDK owns BEGIN / COMMIT / ROLLBACK: a callback that
// ran COMMIT itself would leave the transaction, and its next writes would
// autocommit while the SDK believes it can still roll them back. Same rules
// as the Java SDK's TransactionSqlPolicy.

var singleTokenControl = map[string]bool{
	"ABORT": true, "BEGIN": true, "COMMIT": true, "END": true,
	"RELEASE": true, "ROLLBACK": true, "SAVEPOINT": true,
}

var transactionSettings = map[string]bool{
	"DEFAULT_TRANSACTION_ISOLATION": true, "DEFAULT_TRANSACTION_READ_ONLY": true,
	"DEFAULT_TRANSACTION_DEFERRABLE": true, "TRANSACTION_ISOLATION": true,
	"TRANSACTION_READ_ONLY": true, "TRANSACTION_DEFERRABLE": true,
}

// transactionSQLRefusal returns why sql is refused in a managed transaction,
// or "" when it may run.
func transactionSQLRefusal(sql string) string {
	tokens, complete, separator := scanTransactionSQL(sql)
	if !complete || separator || len(tokens) == 0 {
		return "transaction SQL must be one complete application statement without semicolons"
	}
	at := func(i int) string {
		if i < len(tokens) {
			return tokens[i]
		}
		return ""
	}
	first, second, third, fourth, fifth := at(0), at(1), at(2), at(3), at(4)
	setting := second
	if second == "LOCAL" || second == "SESSION" {
		setting = third
	}
	if singleTokenControl[first] ||
		(first == "START" && second == "TRANSACTION") ||
		(first == "PREPARE" && second == "TRANSACTION") ||
		(first == "SET" && (second == "TRANSACTION" ||
			(second == "SESSION" && third == "CHARACTERISTICS" && fourth == "AS" && fifth == "TRANSACTION") ||
			isTransactionSetting(setting))) ||
		(first == "RESET" && (second == "ALL" || isTransactionSetting(second))) {
		return "transaction-control SQL is managed by the SDK"
	}
	return ""
}

func isTransactionSetting(token string) bool {
	if len(token) >= 2 && strings.HasPrefix(token, `"`) && strings.HasSuffix(token, `"`) {
		token = token[1 : len(token)-1]
	}
	return transactionSettings[token]
}

func isIdentPart(r rune) bool {
	return r == '_' || r == '$' || unicode.IsLetter(r) || unicode.IsDigit(r)
}

func scanTransactionSQL(sql string) (tokens []string, complete bool, separator bool) {
	runes := []rune(sql)
	n := len(runes)
	i := 0
	hasPrefix := func(at int, s string) bool {
		rs := []rune(s)
		if at+len(rs) > n {
			return false
		}
		for k, r := range rs {
			if runes[at+k] != r {
				return false
			}
		}
		return true
	}
	for i < n {
		ch := runes[i]
		switch {
		case unicode.IsSpace(ch) || ch == '\uFEFF':
			i++
		case hasPrefix(i, "--"):
			for i < n && runes[i] != '\n' && runes[i] != '\r' {
				i++
			}
		case hasPrefix(i, "/*"):
			depth := 1
			i += 2
			for i < n && depth > 0 {
				switch {
				case hasPrefix(i, "/*"):
					depth++
					i += 2
				case hasPrefix(i, "*/"):
					depth--
					i += 2
				default:
					i++
				}
			}
			if depth > 0 {
				return tokens, false, false
			}
		case ch == ';':
			return tokens, true, true
		case ch == '\'' || ch == '"':
			backslash := ch == '\'' && i > 0 && (runes[i-1] == 'e' || runes[i-1] == 'E') &&
				(i < 2 || !isIdentPart(runes[i-2]))
			j := i + 1
			for {
				if j >= n {
					return tokens, false, false
				}
				if backslash && runes[j] == '\\' {
					j += 2
					continue
				}
				if runes[j] == ch {
					if j+1 < n && runes[j+1] == ch {
						j += 2
						continue
					}
					break
				}
				j++
			}
			if ch == '"' && len(tokens) < 5 {
				identifier := strings.ReplaceAll(string(runes[i+1:j]), `""`, `"`)
				tokens = append(tokens, `"`+strings.ToUpper(identifier)+`"`)
			}
			i = j + 1
		case ch == '$':
			k := i + 1
			for k < n && runes[k] != '$' && (runes[k] == '_' || unicode.IsLetter(runes[k]) || unicode.IsDigit(runes[k])) {
				k++
			}
			if k < n && runes[k] == '$' && !(k > i+1 && unicode.IsDigit(runes[i+1])) {
				tag := string(runes[i : k+1])
				rest := string(runes[k+1:])
				close := strings.Index(rest, tag)
				if close < 0 {
					return tokens, false, false
				}
				i = k + 1 + len([]rune(rest[:close])) + len([]rune(tag))
			} else {
				i++
			}
		case ch == '_' || unicode.IsLetter(ch):
			start := i
			i++
			for i < n && isIdentPart(runes[i]) {
				i++
			}
			if len(tokens) < 5 {
				tokens = append(tokens, strings.ToUpper(string(runes[start:i])))
			}
		default:
			i++
		}
	}
	return tokens, true, false
}

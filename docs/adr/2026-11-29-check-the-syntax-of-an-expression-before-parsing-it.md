# Check the syntax of an expression with DynamoDB's grammar before parsing it

**Status:** Accepted

## Context

A syntax error in an expression read differently in minidyn and in DynamoDB Local (#188).
Local answers `Invalid <X>Expression: Syntax error; token: "<token>", near: "<context>"`
for every kind of expression (update, condition, filter, key condition, projection) in every
operation. minidyn's Pratt parser (`interpreter/language/parser.go`) gave texts of its own:
`Syntax error: no prefix parse function for = found`, a multi-line text with
`expected next token to be EOF, got IDENT instead`, an unquoted
`Syntax error; token: <EOF>, near: "a"` for a single name, and no label on a condition or an
update.

The label and the text are one problem; the position of the token is another. The parser can
say where it stopped, but it does not stop where Local does. It takes more than Local's grammar
accepts, and reports the first token it cannot continue from, which is not always the token
Local rejects:

- `a = :v b` and `a = :v b = :v` parse: after a complete expression the condition loop of
  `ParseConditionalExpression` reads the next token as a new expression and keeps the last one.
- `a = :v = :v` and `a < :v < :v` parse, left to right, at the same precedence.
- `a + :v = :v` parses, because no `+` is registered for a condition and the loop skips it.
- A single name is a condition in the parser, and needed a special case.
- `BETWEEN` took only a name as a bound, so `a BETWEEN b.c AND :v` was an error and
  `sk BETWEEN :a AND size(sk)` was a call of the `BETWEEN` expression.

Local's rules were probed with the text beside minidyn in `e2e/parity_syntax_error_text_test.go`
(several hundred texts, over every operation that reads an expression):

- The **token** is the first one Local's grammar cannot take, `<EOF>` at the end of the text.
- **near** is the source from the start of the token before it to the end of the token after it.
  The end of the input is the end of the text, so trailing whitespace is part of it, and
  leading whitespace is part of it when the token is the first one.
- Local's **lexer** differs from the interpreter's in what the texts show: a number is its own
  token (`12ab` is `12` and `ab`; `0` is alone, so `007` is `0`, `0`, `7`), a letter starts a name
  (`_a` is `_` and `a`), `:` and `#` start a placeholder only before a word character, and any
  other character is a token of its own, whatever its size in bytes.
- The grammar takes a parenthesized operand where a comparison is expected (`(a) = :v`), and a
  comparison inside parentheses as a condition (`(a = :v) AND b = :v`); a bare path or value is
  not a condition, so the error is at the token after it.

## Decision

`language.CheckSyntax(kind, text)` reads an expression with a recursive descent of Local's
grammar and returns the detail (`token: ..., near: ...`) of the first syntax error, or "". It has
its own lexer (`lexSyntax`) with Local's token rules. The parse functions of the interpreter
(`parseCondition`, `parseUpdate`, `parseProjection`, which cache by text) call it first. A text
with an error is not parsed: its error is the detail, and every front end words it
`Invalid <label>: Syntax error; <detail>` through one type, `syntaxErrorAtToken`. A text that
passes is parsed by the Pratt parser, which builds the tree, as before.

`ValidateExpressionAttributeNamesDeclared` and its siblings report this error before a
placeholder, for every kind of expression, as Local does (it reported only a list index error
before). The text of an expression a native matcher or updater handles is not checked
(`LabeledExpression.SkipSyntax`).

The Pratt parser keeps what it already did, with two changes: a `BETWEEN` bound is an operand
(a path, a call or a parenthesized one), and an update clause used twice is DynamoDB's
`The "SET" section can only be used once in an update expression;`, found after the whole text
parsed, as Local does.

Errors the evaluator finds in a text that parses are labeled the same way. They carry
DynamoDB's text (`language.Error.Bare`) and the caller adds the label: `Invalid function name`,
`The function is not allowed in an update expression`, `... in a condition expression`, `The
function is not allowed to be used this way in an expression`, and `Attribute name is a reserved
keyword`, where the keyword keeps the case it was written in.

The alternatives were considered and rejected:

- **Report the position of the Pratt parser's own errors.** It would keep one grammar, but the
  parser accepts texts Local rejects (above), so those would still pass as valid, and every fix
  would change the parse that evaluation relies on.
- **Replace the Pratt parser with the recursive descent.** The tree, the cache, the evaluator
  and the key condition analysis are built on the Pratt tree. The checker is small (one file) and
  separate, so a mistake in it rejects a text, which the parity suite finds, and never changes
  what an accepted text means.

## Consequences

**Positive.** Every syntax error reads as Local's, in every operation, and the parity harness
compares it in full (the cut after `Syntax error` is gone from the normalizer). A text the
parser used to accept wrongly, such as `a = :v b`, is rejected. Key conditions with a path
operand of `BETWEEN` give Local's `Multiple attribute names used in one condition` and
`BETWEEN operator must have the key attribute as its first operand`, and `begins_with` with a
`size()` operand gives the operand type error.

**Negative.** Callers that matched the old texts (`Syntax error: no prefix parse function ...`,
`SET expression must have at least one action`, `invalid function name; ...`) must match
DynamoDB's. There are now two readers of the grammar, the checker and the parser, and a text
must satisfy both; `TestParserAcceptsWhatSyntaxCheckAccepts` keeps them from disagreeing about a
text the checker takes, and `checkParserErrors` (in the parser's unit tests) and
`TestSyntaxCheckAcceptsTheValidLists` (in the parity suite) do the same for a text the parser or
Local takes. The grammar of an operand is written twice.

**Neutral.** A tab, a newline and a carriage return are white space, and a double quote is a
syntax error, in minidyn as in Local; the parity suite compares texts with them. A function
name, a function used the wrong way and a reserved word are still found when the expression is evaluated, not
when it is validated, so a request that evaluates nothing (a filter on an empty table) does not
report them. The unused names and values are still reported ahead of a generic syntax error by
the pre-check of the write operations (`validateExpressionAttributes`), except where the text has
a list index error. Query and Scan check the syntax first since #242 (see #243).

**Update 2026-12-02 (#375):** the function name, the function used the wrong way and the reserved
word are found when the request is validated now, by `language.StaticError`: one walk of the
parsed tree, from left to right, right after the syntax of each expression and ahead of its
placeholders and operand counts (see D3 in `docs/architecture.md`), so an empty table reports
them too. The evaluator keeps its own checks, which only a tree evaluated without the validation
can reach. `listIndexError`, named in References, is now `syntaxAndStaticError`.

## References

- `interpreter/language/syntax_check.go` — the lexer and the grammar
- `interpreter/language_cache.go` — where the check runs, once per text
- `interpreter/interpreter.go` — `syntaxErrorAtToken`, `expressionMessageError`, `listIndexError`
- `e2e/parity_syntax_error_text_test.go` — the probe, for every operation
- `docs/adr/2026-11-02-parse-each-expression-text-once-in-a-shared-cache.md`
- `docs/adr/2026-11-22-reject-placeholder-list-indexes-like-dynamodb.md`
- #188, #164, #242, #296

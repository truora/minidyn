# Language Interpreter Support

Minidyn evaluates DynamoDB-style expressions for **ConditionExpression**, **FilterExpression**, **KeyConditionExpression**, **ProjectionExpression**, and **UpdateExpression**. Parsing and evaluation live under `interpreter/language`; the high-level API is `interpreter.Language` (`Match`, `Project`, `Update`).

Placeholders work like DynamoDB:

- **Expression attribute names** — identifiers prefixed with `#` (for example `#pk`). Resolve them via `ExpressionAttributeNames` / the corresponding alias maps in code.
- **Expression attribute values** — identifiers prefixed with `:` (for example `:v1`). Resolve them via `ExpressionAttributeValues`.

The grammar below is what the lexer/parser accept; **KeyConditionExpression** uses the same conditional grammar but DynamoDB only allows a restricted subset on keys (partition/sort). Minidyn relies on table/query logic for those constraints.

**Nesting depth.** An expression of 4 KB can nest about 2000 levels (parentheses, `NOT`, a chain of `AND`, a path), and DynamoDB accepts that, so no phase caps the depth. None of them grows the call stack with it either: the syntax check (`CheckSyntax`), the parser, the evaluator (`Eval`, `EvalUpdate`), the text of a tree (`String`) and the walks over a tree (static and operand checks, operator counts, paths) read the expression with a loop and a stack of their own instead of one call per level. This is what lets the 4 KB expressions run under TinyGo's WebAssembly target, whose JavaScript host has a small call stack (#406). A new walk over an expression must do the same: use `walkPreOrder` / `walkPostOrder` (`walk.go`) or a stack like the ones in `eval_tree.go` and `syntax_run.go`.

---

## Conditional expressions (Condition, Filter, Key)

Used for `Match` with `ExpressionTypeConditional`, `ExpressionTypeFilter`, or `ExpressionTypeKey`.

### Types

| Name      | Type     | Short | Supported? |
| --------- | -------- | ----- | ---------- |
| Number    | scalar   | N     | y          |
| String    | scalar   | S     | y          |
| Binary    | scalar   | B     | y          |
| Bool      | scalar   | BOOL  | y          |
| Null      | scalar   | NULL  | y          |
| List      | document | L     | y          |
| Map       | document | M     | y          |
| StringSet | set      | SS    | y          |
| NumberSet | set      | NS    | y          |
| BinarySet | set      | BS    | y          |

### Syntax

| Feature | Syntax | Notes |
| ------- | ------ | ----- |
| Comparators | `=`, `<>`, `<`, `<=`, `>`, `>=` | Ordering comparisons apply to **N**, **S**, and **B** only. |
| BETWEEN | `operand BETWEEN low AND high` | Low/high operands: **N**, **S**, or **B**. |
| IN | `operand IN (a, b, …)` | |
| Logical | `AND`, `OR`, `NOT` | |
| Parentheses | `( condition )` | Grouping |
| Functions | See below | |

### Functions (conditional context)

| Function | Supported? | Notes |
| -------- | ---------- | ----- |
| `attribute_exists(path)` | y | |
| `attribute_not_exists(path)` | y | |
| `attribute_type(path, type)` | y | Second argument is a DynamoDB type token (`S`, `N`, `L`, …). |
| `begins_with(path, substr)` | y | Path: **S** or **B**; substr must match (string or binary). |
| `contains(path, operand)` | y | Path: **S**, **B**, **L**, **SS**, **BS**, or **NS** (not **M**). Operand type must match `contains` rules for that container. |
| `size(path)` | y | **S** (UTF-8 byte length), **B** (byte length), **M** (number of entries), **L** (number of elements), **SS** / **NS** / **BS** (number of elements in the set). |

---

## Projection expressions

Used for `Project` (`ProjectionExpression` in DynamoDB). This is **path-only** syntax: a comma-separated list of document paths. It does **not** accept update clauses (`SET`, `REMOVE`, …) or function calls.

### Supported path forms

| Form | Example | Supported? |
| ---- | ------- | ---------- |
| Top-level name | `ProductId`, `#attr` | y |
| Nested map segments | `a.b.c` | y |
| List index (literal) | `items[0]` | y |
| List index (placeholder or name) | `items[:i]`, `items[#n]`, `items[k]` | **n**, a syntax error (see below) |
| Comma-separated paths | `a, b.c, items[0]` | y |

Rules:

- Each segment after `.` is an identifier (or `#` placeholder).
- `[` … `]` selects a list index; map keys use `.name` rather than `[name]`.
- If a path evaluates to a missing attribute, that path is skipped (no error); the projected map only includes paths that resolved.
- A list index is a **literal**: only digits are allowed between `[` and `]`, in every expression (condition, filter, key condition, projection and update). A placeholder (`l[:i]`, `l[#n]`) a plain name (`l[k]`) or any other token (`l[-1]`, `l[]`) is rejected when the expression is parsed, as DynamoDB Local does, with `Invalid <Expression>: Syntax error; token: ":i", near: "[:i]"`. DynamoDB reports it before it compares the placeholders with the declared ones, so an undefined `:i`, an unused value or an unused name does not change the answer. minidyn used to accept a placeholder index; see [`docs/adr/2026-11-22-reject-placeholder-list-indexes-like-dynamodb.md`](adr/2026-11-22-reject-placeholder-list-indexes-like-dynamodb.md).
  - A literal is **0 to 2147483647** with **no leading zero**, as in DynamoDB Local. A larger one, whatever its size, is `Invalid <Expression>: List index is not within the allowable range; index: [N]`. A literal such as `l[007]`, `l[00]` or `l[01]` is a syntax error that names the token Local's lexer stops at: `Syntax error; token: "0", near: "007"` (`l[01]` gives `token: "1", near: "01]"`). `l[0]` and `l[2147483647]` are valid; no element can be at the largest index, so reading it gives no value and removing it is a no-op.
  - Both are found while the expression is parsed, so they come before the undeclared names, the undefined values and the unused names and values, in every kind of expression. A syntax error anywhere in the same text comes before the range error (the leading zero is one), and the first range error in the text is the one reported. When the text has another syntax error, that error is the one reported, even where a value is undefined or no item is evaluated.
  - An index that reaches the evaluator outside that range can only come from a tree built without the parser: a read reports `invalid list index in a document path` with the path and the reason (the range message), and an **update** (`SET`, `ADD`, `REMOVE`) reports the update expression's invalid document path message plus the field, the path and the reason.

### Syntax errors

A text that does not parse is `Invalid <Expression>: Syntax error; token: "<token>", near: "<context>"` in every kind of expression and every operation, as DynamoDB Local words it (#188). The token is the first one the grammar cannot take, `<EOF>` at the end of the text. `near` is the source from the start of the token before it to the end of the token after it; the end of the input is the end of the text, so trailing whitespace is part of it, and leading whitespace is when the token is the first one. Examples: `SET n = =` gives `token: "=", near: "= ="`, `a = :v AND` gives `token: "<EOF>", near: "AND"`, `a` gives `token: "<EOF>", near: "a"`.

- `language.CheckSyntax` reads the grammar with its own lexer, which splits tokens as Local does: a number is a token of its own (`12ab` is `12` and `ab`, `007` is `0`, `0`, `7`), a name starts with a letter (`_a` is `_` and `a`), `:` and `#` start a placeholder only before a letter, digit or `_`, and any other character is a token (`'`, `$`, `é`).
- In a condition, a filter and a key condition an operand alone is no condition (`a`, `(a) AND b = :v`), a comparison is no operand (`(a = :v) = :v`, `a = :v = :v`), `BETWEEN` and `IN` take operands, and a function call may stand alone. In an update, the clauses are `SET path = value`, `REMOVE path`, `ADD path :value` and `DELETE path :value`, a value is an operand or a sum or difference of two, a parenthesized sum (`(a + :v)`) is a whole value (no operator follows it, and nothing after an operator is a sum: `:v - (a - :w)` is a syntax error at the inner `-`), and a clause used twice is `The "SET" section can only be used once in an update expression;`, found after the whole text parsed.
- A tab, a newline and a carriage return are white space, and `near` keeps them as written. A double quote is a token no rule takes, so a text with one is a syntax error (`a = :v"` gives `token: """, near: ":v""`). DynamoDB Local answers the same, in every kind of expression.
- A function that does not exist, a function used where it is not allowed and a reserved word are `Invalid <Expression>: Invalid function name; function: foo`, `... The function is not allowed in an update expression; function: size`, `... The function is not allowed in a condition expression; function: if_not_exists`, `... The function is not allowed to be used this way in an expression; function: size` and `... Attribute name is a reserved keyword; reserved keyword: name` (the keyword as written), found before any item is read (#338, `language.StaticError`), on an empty table as on a full one, in every kind of expression and every operation. DynamoDB Local walks the expression once, from left to right, a call before its operands, and reports the first problem:
  - a name that is not one of DynamoDB's functions, in the case it is written (`SIZE(a)` is invalid);
  - in a condition, filter or key condition: a function that is not a condition (`size`) as a condition (`size(a)`, `NOT size(a)`, `a = :v AND size(b)`), a condition function as an operand (`contains(a, :v) = :v`, `attribute_exists(attribute_exists(a))`, as a bound of `BETWEEN`, in `IN`, or as an argument), and `if_not_exists` or `list_append` anywhere (`not allowed in a condition expression`);
  - in an update: every function but `if_not_exists` and `list_append` (`not allowed in an update expression`); `list_append` only as the whole value of a `SET` (in a sum, or as an argument of `list_append` or `if_not_exists` it is `not allowed to be used this way`), `if_not_exists` anywhere an operand is;
  - a reserved word at any step of a path (`a.name`, `a[0].b.status`), in any case; a `#placeholder` is not one;
  - a literal list index above the range is one more problem of the same walk, in the order of the text.
  The walk comes after the syntax and before the placeholders (an undeclared name, an undefined value) and before the operand counts, and each expression is checked in full before the next one (the update before the condition). A request that has one of these and an unused placeholder reports the unused one first in the write operations (the front ends' pre-check, #243), and the problem first in a Query or a Scan, as Local does.

---

## Update expressions

Used for `Update` (`UpdateExpression`). Clauses are **`SET`**, **`REMOVE`**, **`ADD`**, and **`DELETE`**. You can repeat clauses (for example `SET … REMOVE …`) and list multiple actions after one keyword where the grammar allows.

### Clause overview

| Clause | Syntax pattern | Supported? |
| ------ | -------------- | ---------- |
| SET | `SET path = value [, path = value] …` | y |
| REMOVE | `REMOVE path [, path] …` | y |
| ADD | `ADD path value [, path value] …` | y |
| DELETE | `DELETE path value [, path value] …` | y |

### SET value features

- **Arithmetic** in value position: `+` and `-` between **numbers** (including placeholders that evaluate to numbers).
- **Nested assignment**: map keys and list indexes on the left-hand side (for example `map.k = :x`, `list[0] = :y`).
- **Functions in updates** — only these are allowed in update value expressions:

| Function | Supported? |
| -------- | ---------- |
| `if_not_exists(path, value)` | y |
| `list_append(list1, list2)` | y |

Other functions (`size`, `attribute_exists`, `begins_with`, `contains`, …) are **not** valid inside update values; they are rejected as “not allowed in an update expression.”

### ADD / DELETE

- **ADD**: numeric addition, or set union for **SS** / **NS** / **BS** (per DynamoDB rules).
- **DELETE**: removes elements from **SS** / **NS** / **BS**.

---

## Native interpreter overrides

If built-in evaluation is wrong or incomplete for your case, the **native interpreter** lets you register custom matchers or updaters (see the main `README.md` “Developer notes” / native interpreter section). That path bypasses the tables above for the expressions you override.

A registration belongs to the table it was made for and lives as long as that table. Deleting the table (`DeleteTable`, or `Reset` on the server client) drops its matchers and updaters, so a table created again under the same name starts without them: register them again after creating it. `ClearTable` and `ClearAllTables` remove data only, so they keep the registrations.

`SetInterpreter` on the `aws-v2/client` client accepts any `interpreter.Interpreter`, not only `*interpreter.Native`. `GetNativeInterpreter` returns `nil` once an interpreter that is not a `*interpreter.Native` was set. An interpreter can also implement `HasMatcher`, `HasUpdater` (to own expression texts that are not DynamoDB syntax) and `ForgetTable` (to drop its per-table state when a table is deleted).

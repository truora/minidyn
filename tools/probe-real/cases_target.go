package main

func init() {
	register(Case{
		Name:  "TargetPrefix",
		Issue: "#415: wrong service prefix, old API version, missing or dot-less X-Amz-Target",
		Run: func(p *Probe) {
			for _, t := range []string{
				"DynamoDB_20120810.ListTables",
				"Foo_2012.ListTables",
				"a.b.ListTables",
				".ListTables",
				"dynamodb_20120810.ListTables",
				"DynamoDB_20111205.ListTables",
				"DynamoDB_20120810.NoSuchOperation",
				"DynamoDB_20120810.",
				"ListTables",
				"",
			} {
				r := p.CallTarget(t, false, `{}`)
				p.Note("target %q -> %s", t, r.Short())
			}

			r := p.CallTarget("", true, `{}`)
			p.Note("no X-Amz-Target header -> %s", r.Short())
		},
	})
}

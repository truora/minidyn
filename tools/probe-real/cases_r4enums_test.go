package main

import "testing"

func TestR4enumWinners(t *testing.T) {
	const (
		detected = "400 ValidationException: 2 validation errors detected: "
		noTable  = "; Value null at 'tableName' failed to satisfy constraint: Member must not be null"
	)

	for answer, want := range map[string]string{
		"400 ValidationException: Failed to satisfy constraint: Member must satisfy enum value set: [ALL_OLD, UPDATED_OLD, ALL_NEW, UPDATED_NEW, NONE]": "RV",
		detected + "Value 'BOGUS' at 'returnValues' failed to satisfy constraint: Member must satisfy enum value set: " +
			"[ALL_NEW, UPDATED_OLD, ALL_OLD, NONE, UPDATED_NEW]" + noTable: "RV+aggregated",
		detected + "Value 'BOGUS' at 'returnValuesOnConditionCheckFailure' failed" + noTable: "RVOCCF+aggregated",
		"400 ResourceNotFoundException: Requested resource not found":                        "OTHER",
	} {
		if got := r4enumWinners(answer); got != want {
			t.Errorf("r4enumWinners(%q) = %q, want %q", answer, got, want)
		}
	}
}

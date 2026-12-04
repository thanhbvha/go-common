package validator

import "testing"

func TestInvalidInputsReturnError(t *testing.T) {
	v, err := New(nil)
	if err != nil {
		t.Fatal(err)
	}
	var ptr *struct{ Name string }
	for _, input := range []any{nil, ptr, 42, "value"} {
		if _, err := v.Validate(input); err == nil {
			t.Fatalf("accepted invalid input %#v", input)
		}
	}
}

func TestValidationUsesJSONFields(t *testing.T) {
	input := struct {
		Email string `json:"email" validate:"required,email"`
	}{}
	v, err := New(nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := v.Validate(input)
	if err != nil || len(got) != 1 || got[0].FailedField != "email" {
		t.Fatalf("validation = %+v, %v", got, err)
	}
}

func TestViolationsUseFullFieldPathAndParam(t *testing.T) {
	type item struct {
		Name string `json:"name" validate:"required,min=5"`
	}
	type request struct {
		Items []item `json:"items" validate:"dive"`
		Owner item   `json:"owner"`
	}
	input := request{Items: []item{{Name: "ok-name"}, {Name: "abc"}}}
	got, err := Validate(&input)
	if err != nil || len(got) != 2 {
		t.Fatalf("validation = %+v, %v", got, err)
	}
	want := []struct{ field, tag, param string }{{"items[1].name", "min", "5"}, {"owner.name", "required", ""}}
	for i, w := range want {
		if got[i].FailedField != w.field || got[i].Tag != w.tag || got[i].Param != w.param {
			t.Errorf("violation %d = %+v, want %+v", i, got[i], w)
		}
	}
}

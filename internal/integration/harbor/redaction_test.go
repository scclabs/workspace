/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package harbor

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestHarborCredentialsRedactedInFormatters(t *testing.T) {
	const rawPass = "super-secret-harbor-password-123"
	const rawRobotSec = "super-secret-robot-token-456"

	cfg := Config{
		URL:      "https://harbor.example.com",
		Username: "ws-manager",
		Password: rawPass,
	}
	for _, rendered := range []string{
		cfg.String(),
		fmt.Sprintf("%v", cfg),
		fmt.Sprintf("%+v", cfg),
		fmt.Sprintf("%#v", cfg),
	} {
		if strings.Contains(rendered, rawPass) {
			t.Errorf("Config formatter leaked password: %s", rendered)
		}
		if !strings.Contains(rendered, RedactedValue) {
			t.Errorf("Config formatter missing %s: %s", RedactedValue, rendered)
		}
	}

	robot := RobotAccount{
		ID:        7,
		Name:      "robot$team-a-pull-a",
		Secret:    rawRobotSec,
		ExpiresAt: time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC),
	}
	for _, rendered := range []string{
		robot.String(),
		fmt.Sprintf("%v", robot),
		fmt.Sprintf("%+v", robot),
		fmt.Sprintf("%#v", robot),
	} {
		if strings.Contains(rendered, rawRobotSec) {
			t.Errorf("RobotAccount formatter leaked secret: %s", rendered)
		}
		if !strings.Contains(rendered, RedactedValue) {
			t.Errorf("RobotAccount formatter missing %s: %s", RedactedValue, rendered)
		}
	}
}

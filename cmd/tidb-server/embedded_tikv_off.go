// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build !tidbone

package main

import (
	"flag"
	"os"
	"time"

	"github.com/pingcap/tidb/pkg/config"
)

// Builds without the tidbone tag have no embedded TiKV.
func registerEmbeddedTiKVFlags(*flag.FlagSet) {}

func preflightEmbeddedTiKV(*config.Config) *embeddedGuardResult { return nil }

func startEmbeddedTiKV(*embeddedGuardResult) {}

func isEmbeddedTiKVActive() bool { return false }

func configuredEmbeddedShutdownBudget() (time.Duration, time.Duration) {
	return resolveEmbeddedShutdownBudget(defaultEmbeddedShutdownBudget, false, os.Getenv(embeddedShutdownBudgetEnv)), time.Minute
}

func stopEmbeddedTiKV() error { return nil }

func stopEmbeddedTiKVWithBudget(bool, time.Duration) error { return nil }

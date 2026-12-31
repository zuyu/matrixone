// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mergecte

import (
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCrewBatchGap(t *testing.T) {
	const workers = 4
	c := newCrew(workers)
	defer c.stop()
	now := time.Now()
	require.False(t, c.longGap(now))
	c.lastBatch = now
	require.False(t, c.longGap(now.Add(crewSpin)))
	require.True(t, c.longGap(now.Add(crewSpin+time.Nanosecond)))

	// Publish the next generation both immediately after completion and
	// after every worker has entered Wait. Each worker owns one counter.
	var calls [workers]int
	for round := 1; round <= 128; round++ {
		c.park = round%2 == 0
		c.run(func(w int) { calls[w]++ })
		for _, count := range calls {
			require.Equal(t, round, count)
		}
		if round%4 == 0 {
			for {
				c.mu.Lock()
				asleep := c.sleepers
				c.mu.Unlock()
				if asleep == workers-1 {
					break
				}
				runtime.Gosched()
			}
		}
	}
	// A worker arriving after a broadcast must see the newer generation.
	c.sleep(c.gen.Load() - 1)
}

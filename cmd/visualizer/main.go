package main

import (
	"flag"
	"fmt"
	"math"
	"math/rand"
	"mynk8/canproc/pkg/instrument"
	"os"
	"os/signal"
	"regexp"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"
)

// ANSI escape sequences for colors and cursor control
const (
	Reset   = "\033[0m"
	Bold    = "\033[1m"
	Green   = "\033[32m"
	Yellow  = "\033[33m"
	Cyan    = "\033[36m"
	Gray    = "\033[90m"
	BgRun   = "\033[48;5;22m"
	BgFin   = "\033[48;5;94m"
	BgDone  = "\033[48;5;52m"
	Red     = "\033[31m"
	HideCur = "\033[?25l"
	ShowCur = "\033[?25h"
	Clear   = "\033[2J"
	Home    = "\033[H"
)

type GoroutineState struct {
	GID       int64
	Name      string
	Status    string // "running", "finished", or "done"
	StartTime time.Time
	EndTime   time.Time
}

var (
	gs = make(map[int64]*GoroutineState)
	mu sync.RWMutex
)

var (
	workerCounter int64
	muCounter     sync.Mutex
	rng           = rand.New(rand.NewSource(time.Now().UnixNano()))
	rngMu         sync.Mutex
)

var ansiRx = regexp.MustCompile(`\x1b\[[0-9;]*m`)

func stripANSI(s string) string {
	return ansiRx.ReplaceAllString(s, "")
}

func visibleLen(s string) int {
	return utf8.RuneCountInString(stripANSI(s))
}

func launchGoroutines(count int) {
	for i := 0; i < count; i++ {
		muCounter.Lock()
		idx := workerCounter
		workerCounter++
		muCounter.Unlock()

		name := fmt.Sprintf("w-%d", idx)
		go func(n string) {
			gid := instrument.BeginCoroutine(n)
			min := 3 * time.Second
			max := 15 * time.Second
			rngMu.Lock()
			sleep := min + time.Duration(rng.Int63n(int64(max-min)))
			rngMu.Unlock()
			time.Sleep(sleep)
			instrument.EndCoroutine(gid)
		}(name)
	}
}

func clearGoroutines() {
	mu.Lock()
	defer mu.Unlock()
	gs = make(map[int64]*GoroutineState)
}

func updateGoroutineState(ev instrument.Event) {
	mu.Lock()
	defer mu.Unlock()

	switch ev.Type {
	case instrument.EvGStart:
		gs[ev.GID] = &GoroutineState{
			GID:       ev.GID,
			Name:      ev.Name,
			Status:    "running",
			StartTime: time.Unix(0, ev.TS),
		}
	case instrument.EvGEnd:
		if g, ok := gs[ev.GID]; ok {
			g.Status = "finished"
			g.EndTime = time.Unix(0, ev.TS)
		}
	}
}

func updateStates() {
	mu.Lock()
	defer mu.Unlock()
	now := time.Now()
	for _, g := range gs {
		if g.Status == "finished" {
			if now.Sub(g.EndTime) > 2*time.Second {
				g.Status = "done"
			}
		}
	}
}

func renderGrid() {
	mu.RLock()
	defer mu.RUnlock()

	fmt.Print(Clear + Home)

	run := 0
	fin := 0
	done := 0
	for _, g := range gs {
		switch g.Status {
		case "running":
			run++
		case "finished":
			fin++
		case "done":
			done++
		}
	}

	fmt.Printf("%s%s%s  run:%d fin:%d done:%d total:%d \n",
		Bold, time.Now().Format("15:04:05"), Reset, run, fin, done, len(gs))

	if len(gs) == 0 {
		fmt.Printf("%snone yet%s\n", Gray, Reset)
		return
	}

	type kv struct {
		id int64
		g  *GoroutineState
	}

	var list []kv
	for id, g := range gs {
		list = append(list, kv{id: id, g: g})
	}

	sort.Slice(list, func(i, j int) bool {
		pri := map[string]int{"running": 0, "finished": 1, "done": 2}
		if pri[list[i].g.Status] != pri[list[j].g.Status] {
			return pri[list[i].g.Status] < pri[list[j].g.Status]
		}
		return list[i].id > list[j].id
	})

	const maxRows = 4
	const maxCols = 5

	if len(list) > maxRows*maxCols {
		list = list[:maxRows*maxCols]
	}

	type box struct {
		bg    string
		lines []string
		w     int
		statI int
	}

	var cells []box
	for _, item := range list {
		g := item.g

		var bg, fg string
		switch g.Status {
		case "running":
			bg = BgRun
			fg = Green
		case "finished":
			bg = BgFin
			fg = Yellow
		case "done":
			bg = BgDone
			fg = Red
		}

		name := g.Name
		if len(name) > 30 {
			name = name[:30] + "…"
		}

		var dur time.Duration
		if g.Status == "running" {
			dur = time.Since(g.StartTime)
		} else {
			dur = g.EndTime.Sub(g.StartTime)
		}

		var stat string
		var symbol string
		if g.Status == "running" {
			if int(time.Since(g.StartTime).Milliseconds()/400)%2 == 0 {
				symbol = "●"
			} else {
				symbol = "○"
			}
			stat = fmt.Sprintf("%s run", symbol)
		} else if g.Status == "finished" {
			stat = "○ fin"
		} else {
			stat = "○ done"
		}

		topPad := 1
		botPad := 1

		var lines []string
		for i := 0; i < topPad; i++ {
			lines = append(lines, "")
		}

		lines = append(lines, name)
		lines = append(lines, fmt.Sprintf("G%d  %s", g.GID, dur.Truncate(10*time.Millisecond)))

		statIndex := len(lines)
		lines = append(lines, fmt.Sprintf("%s%s%s", fg, stat, Reset))

		for i := 0; i < botPad; i++ {
			lines = append(lines, "")
		}

		maxW := 0
		for _, ln := range lines {
			if l := visibleLen(ln); l > maxW {
				maxW = l
			}
		}

		cells = append(cells, box{bg: bg, lines: lines, w: maxW, statI: statIndex})
	}

	globalW := 0
	for _, cell := range cells {
		if cell.w > globalW {
			globalW = cell.w
		}
	}

	globalH := 0
	for _, cell := range cells {
		if len(cell.lines) > globalH {
			globalH = len(cell.lines)
		}
	}

	if len(cells) == 0 {
		fmt.Printf("%s●%s run  %s○%s fin  %s○%s done\n", Green, Reset, Yellow, Reset, Red, Reset)
		return
	}

	cols := int(math.Ceil(float64(len(cells)) / float64(maxRows)))
	if cols < 1 {
		cols = 1
	}
	if cols > maxCols {
		cols = maxCols
	}

	rows := int(math.Ceil(float64(len(cells)) / float64(cols)))

	leftPad := 1
	rightPad := 1

	for r := 0; r < rows; r++ {
		for line := 0; line < globalH; line++ {
			for c := 0; c < cols && r*cols+c < len(cells); c++ {
				cell := cells[r*cols+c]
				text := ""
				if line < len(cell.lines) {
					text = cell.lines[line]
				}
				visLen := visibleLen(text)
				padding := globalW - visLen
				if padding < 0 {
					padding = 0
				}
				fmt.Print(cell.bg)
				fmt.Print(strings.Repeat(" ", leftPad))
				if line == cell.statI {
					fmt.Print(Reset)
					fmt.Print(text)
					fmt.Print(cell.bg)
				} else {
					fmt.Print(text)
				}
				fmt.Print(strings.Repeat(" ", rightPad+padding))
				fmt.Print(Reset)
				if c < cols-1 && r*cols+c+1 < len(cells) {
					fmt.Print("  ")
				}
			}
			fmt.Println()
		}
		fmt.Println()
	}

	fmt.Printf("%s●%s run  %s○%s fin  %s○%s done\n", Green, Reset, Yellow, Reset, Red, Reset)
}

func main() {
	count := flag.Int("n", 10, "number of goroutines to launch")
	flag.Parse()

	defer func() {
		fmt.Print(ShowCur + Reset + Clear + Home)
	}()

	fmt.Print(Clear + Home + HideCur)

	go func() {
		for ev := range instrument.EventBus() {
			updateGoroutineState(ev)
		}
	}()

	go func() {
		ticker := time.NewTicker(120 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				updateStates()
				renderGrid()
			}
		}
	}()

	restartChan := make(chan os.Signal, 1)
	signal.Notify(restartChan, syscall.SIGUSR1)

	go func() {
		for range restartChan {
			clearGoroutines()
			launchGoroutines(*count)
		}
	}()

	exitChan := make(chan os.Signal, 1)
	signal.Notify(exitChan, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-exitChan
		fmt.Print(ShowCur + Reset + Clear + Home)
		os.Exit(0)
	}()

	launchGoroutines(*count)

	select {}
}

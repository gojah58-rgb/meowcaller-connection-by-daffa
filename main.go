// callbot: sidecar Go untuk menelpon grup WhatsApp dan memutar video (pakai meowcaller).
// Dijalankan otomatis oleh index.js. Perintah masuk lewat HTTP lokal (127.0.0.1).
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/purpshell/meowcaller"
	_ "modernc.org/sqlite"

	// meowcaller terbaru memakai fork whatsmeow "hypermeow" (package-nya tetap bernama whatsmeow)
	whatsmeow "github.com/polymorfa/hypermeow"
	"github.com/polymorfa/hypermeow/store/sqlstore"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

const fps = 24

var (
	wa       *whatsmeow.Client
	mc       *meowcaller.Client
	ffmpeg   = env("FFMPEG_PATH", "ffmpeg")
	videoDir = env("VIDEO_DIR", ".")

	mu     sync.Mutex
	active *session
)

type session struct {
	call   *meowcaller.Call
	cancel context.CancelFunc
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	ctx := context.Background()
	phone := os.Getenv("CALLBOT_PHONE")

	container, err := sqlstore.New(ctx, "sqlite",
		"file:callbot.db?_pragma=foreign_keys(1)&_pragma=busy_timeout(10000)",
		waLog.Stdout("DB", "ERROR", true))
	if err != nil {
		log.Fatalf("gagal buka database: %v", err)
	}
	device, err := container.GetFirstDevice(ctx)
	if err != nil {
		log.Fatalf("gagal ambil device: %v", err)
	}

	wa = whatsmeow.NewClient(device, waLog.Stdout("WA", "ERROR", true))
	mc = meowcaller.NewClient(wa) // wajib dibuat SEBELUM Connect
	wa.AddEventHandler(func(evt interface{}) {
		switch evt.(type) {
		case *events.PairSuccess:
			log.Println("[callbot] pairing berhasil")
		case *events.Connected:
			log.Println("[callbot] terhubung ke WhatsApp")
		case *events.LoggedOut:
			log.Println("[callbot] logout dari WhatsApp. Hapus callbot.db lalu pairing ulang.")
		}
	})

	if wa.Store.ID == nil {
		if phone == "" {
			log.Println("[callbot] belum login. Isi CALLBOT_PHONE di index.js (contoh 628123456789) lalu restart.")
			os.Exit(2)
		}
		if err := wa.Connect(); err != nil {
			log.Fatalf("gagal connect: %v", err)
		}
		time.Sleep(3 * time.Second)
		code, err := wa.PairPhone(ctx, phone, true, whatsmeow.PairClientChrome, "Chrome (Linux)")
		if err != nil {
			log.Fatalf("gagal minta kode pairing: %v", err)
		}
		fmt.Printf("\n[callbot] KODE PAIRING untuk +%s : %s\nMasukkan di WhatsApp > Perangkat tertaut > Tautkan dengan nomor telepon.\n\n", phone, code)
	} else if err := wa.Connect(); err != nil {
		log.Fatalf("gagal connect: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/call", handleCall)
	mux.HandleFunc("/hangup", handleHangup)
	go func() {
		addr := "127.0.0.1:" + env("CALLBOT_PORT", "8787")
		log.Printf("[callbot] HTTP di %s", addr)
		log.Fatal(http.ListenAndServe(addr, mux))
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	wa.Disconnect()
}

func handleCall(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Kind   string `json:"kind"` // "group" (default) atau "user" (telepon 1:1 ke nomor)
		Target string `json:"target"`
		File   string `json:"file"`
		Video  *bool  `json:"video"`
		// Loops: berapa kali video diputar ulang (0 = ulang terus sampai /hangup atau batas waktu)
		Loops int `json:"loops"`
		// MaxMinutes: batas durasi panggilan sejak tersambung (0 = tanpa batas)
		MaxMinutes int `json:"max_minutes"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Target == "" {
		http.Error(w, "request tidak valid", http.StatusBadRequest)
		return
	}
	if !wa.IsConnected() || !wa.IsLoggedIn() {
		http.Error(w, "callbot belum terhubung/login ke WhatsApp", http.StatusServiceUnavailable)
		return
	}
	if req.Kind == "user" && wa.Store.ID != nil {
		user := strings.SplitN(strings.SplitN(req.Target, "@", 2)[0], ":", 2)[0]
		if user == wa.Store.ID.User {
			http.Error(w, "target adalah nomor callbot sendiri, pakai nomor lain sebagai owner", http.StatusBadRequest)
			return
		}
	}
	file := filepath.Join(videoDir, filepath.Base(req.File))
	if _, err := os.Stat(file); err != nil {
		http.Error(w, "file tidak ditemukan: "+filepath.Base(req.File), http.StatusNotFound)
		return
	}
	withVideo := req.Video == nil || *req.Video

	mu.Lock()
	if active != nil {
		mu.Unlock()
		http.Error(w, "masih ada panggilan aktif", http.StatusConflict)
		return
	}
	callCtx, cancel := context.WithCancel(context.Background())
	s := &session{cancel: cancel}
	active = s
	mu.Unlock()

	release := func() {
		cancel()
		mu.Lock()
		if active == s {
			active = nil
		}
		mu.Unlock()
	}

	timer := time.AfterFunc(25*time.Second, cancel) // batas waktu membuat panggilan
	var call *meowcaller.Call
	var err error
	if req.Kind == "user" {
		call, err = mc.CallWithOptions(callCtx, req.Target, meowcaller.CallOptions{Video: withVideo})
	} else {
		call, err = mc.GroupCallByIDWithOptions(callCtx, req.Target,
			meowcaller.GroupCallOptions{GroupJID: req.Target, Video: withVideo})
	}
	timer.Stop()
	if err != nil {
		release()
		http.Error(w, "gagal menelpon: "+err.Error(), http.StatusBadGateway)
		return
	}
	s.call = call

	var started atomic.Bool
	var once sync.Once
	start := func() {
		once.Do(func() {
			started.Store(true)
			if req.MaxMinutes > 0 {
				time.AfterFunc(time.Duration(req.MaxMinutes)*time.Minute, func() {
					log.Printf("[callbot] batas %d menit tercapai, menutup panggilan", req.MaxMinutes)
					_ = call.Hangup()
					cancel()
				})
			}
			go play(callCtx, call, file, withVideo, req.Loops)
		})
	}
	call.OnReady(start)
	call.OnStateChange(func(p meowcaller.CallPhase) {
		log.Printf("[callbot] fase panggilan: %v", p)
		if p == meowcaller.CallPhaseActive {
			start()
		}
	})
	call.OnEnd(func(reason string) {
		log.Printf("[callbot] panggilan berakhir: %s", reason)
		release()
	})
	// Tidak ada yang mengangkat dalam 90 detik -> tutup
	time.AfterFunc(90*time.Second, func() {
		if !started.Load() {
			log.Println("[callbot] tidak ada yang mengangkat, panggilan ditutup")
			_ = call.Hangup()
			release()
		}
	})

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "id": call.ID()})
}

func handleHangup(w http.ResponseWriter, r *http.Request) {
	mu.Lock()
	s := active
	mu.Unlock()
	if s == nil {
		http.Error(w, "tidak ada panggilan aktif", http.StatusNotFound)
		return
	}
	if s.call != nil {
		_ = s.call.Hangup()
	}
	s.cancel()
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"ok":true}`))
}

// play memutar file berulang (loops kali, 0 = tanpa henti) lalu menutup panggilan.
func play(ctx context.Context, call *meowcaller.Call, file string, withVideo bool, loops int) {
	log.Printf("[callbot] media mulai: %s (video=%v, loops=%d)", file, withVideo, loops)
	for i := 0; loops == 0 || i < loops; i++ {
		if ctx.Err() != nil {
			return
		}
		began := time.Now()
		log.Printf("[callbot] putaran %d", i+1)
		playOnce(ctx, call, file, withVideo)
		if ctx.Err() != nil {
			return
		}
		if time.Since(began) < 2*time.Second {
			log.Println("[callbot] putaran selesai terlalu cepat (file rusak/ffmpeg gagal?), berhenti")
			break
		}
	}
	if ctx.Err() != nil {
		return
	}
	time.Sleep(2 * time.Second)
	log.Println("[callbot] selesai, menutup panggilan")
	_ = call.Hangup()
}

// playOnce memutar audio + video dari file satu kali penuh.
func playOnce(ctx context.Context, call *meowcaller.Call, file string, withVideo bool) {
	var wg sync.WaitGroup

	// ---- audio: mp4 -> PCM 16 kHz mono -> Player ----
	wg.Add(1)
	go func() {
		defer wg.Done()
		cmd := exec.CommandContext(ctx, ffmpeg, "-v", "error", "-i", file,
			"-vn", "-ac", "1", "-ar", "16000", "-f", "s16le", "pipe:1")
		out, err := cmd.StdoutPipe()
		if err != nil {
			log.Printf("[callbot] audio pipe: %v", err)
			return
		}
		if err := cmd.Start(); err != nil {
			log.Printf("[callbot] ffmpeg audio gagal start: %v", err)
			return
		}
		fin := make(chan struct{})
		var once sync.Once
		pl := meowcaller.NewPlayer()
		pl.OnFinish(func() { once.Do(func() { close(fin) }) })
		call.Subscribe(pl)
		pl.Play(meowcaller.PCMStream(out))
		select {
		case <-fin:
		case <-ctx.Done():
			pl.Stop()
		}
		_ = cmd.Wait()
	}()

	// ---- video: mp4 -> H.264 Annex-B -> access unit per frame ----
	if withVideo {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cmd := exec.CommandContext(ctx, ffmpeg, "-v", "error", "-i", file, "-an",
				"-vf", fmt.Sprintf("scale=w=640:h=640:force_original_aspect_ratio=decrease:force_divisible_by=2,fps=%d", fps),
				"-c:v", "libx264", "-profile:v", "baseline", "-level", "3.1", "-pix_fmt", "yuv420p",
				"-preset", "veryfast", "-bf", "0", "-g", strconv.Itoa(fps),
				"-x264-params", "aud=1:repeat-headers=1:scenecut=0",
				"-f", "h264", "pipe:1")
			out, err := cmd.StdoutPipe()
			if err != nil {
				log.Printf("[callbot] video pipe: %v", err)
				return
			}
			if err := cmd.Start(); err != nil {
				log.Printf("[callbot] ffmpeg video gagal start: %v", err)
				return
			}
			aus := make(chan []byte, 64)
			go splitAnnexB(ctx, out, aus)

			step := time.Second / time.Duration(fps)
			tick := time.NewTicker(step)
			defer tick.Stop()
			sent, failed := 0, 0
			for au := range aus {
				select {
				case <-tick.C:
				case <-ctx.Done():
					return
				}
				if err := call.SendVideoWithDuration(au, step); err != nil {
					failed++
					if failed == 1 || failed%100 == 0 {
						log.Printf("[callbot] kirim video gagal (%d kali): %v", failed, err)
					}
				} else {
					sent++
				}
			}
			_ = cmd.Wait()
			log.Printf("[callbot] video selesai: %d frame terkirim, %d gagal", sent, failed)
		}()
	}

	wg.Wait()
}

// splitAnnexB memecah stream H.264 Annex-B jadi access unit; batas AU = NAL tipe 9 (AUD).
func splitAnnexB(ctx context.Context, r io.Reader, out chan<- []byte) {
	defer close(out)
	emit := func(b []byte) bool {
		au := make([]byte, len(b))
		copy(au, b)
		select {
		case out <- au:
			return true
		case <-ctx.Done():
			return false
		}
	}
	var buf []byte
	chunk := make([]byte, 64*1024)
	for {
		n, err := r.Read(chunk)
		buf = append(buf, chunk[:n]...)
		for {
			idx := nextAUD(buf, 5)
			if idx < 0 {
				break
			}
			if !emit(buf[:idx]) {
				return
			}
			buf = buf[idx:]
		}
		if err != nil {
			if len(buf) > 0 {
				emit(buf)
			}
			return
		}
	}
}

func nextAUD(b []byte, from int) int {
	for i := from; i+3 < len(b); i++ {
		if b[i] == 0 && b[i+1] == 0 && b[i+2] == 1 && b[i+3]&0x1f == 9 {
			if b[i-1] == 0 {
				return i - 1
			}
			return i
		}
	}
	return -1
}

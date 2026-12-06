package main

import (
	"database/sql"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"time"

	_ "github.com/lib/pq"
)

type Section struct {
	SectionID     string `json:"sectionId"`
	CourseCode    string `json:"courseCode"`
	Title         string `json:"title"`
	Schedule      string `json:"schedule"`
	Room          string `json:"room"`
	Instructor    string `json:"instructor"`
	Capacity      int    `json:"capacity"`
	EnrolledCount int    `json:"enrolledCount"`
	Status        string `json:"status"`
}

var db *sql.DB

func initDB() {
	var err error
	dsn := os.Getenv("DATABASE_URL")
	for i := 0; i < 15; i++ {
		db, err = sql.Open("postgres", dsn)
		if err == nil && db.Ping() == nil {
			break
		}
		time.Sleep(2 * time.Second)
	}
	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS sections (
			section_id VARCHAR(32) PRIMARY KEY,
			course_code VARCHAR(32) NOT NULL,
			title VARCHAR(128) NOT NULL,
			schedule VARCHAR(64) NOT NULL,
			room VARCHAR(32) NOT NULL,
			instructor VARCHAR(64) NOT NULL,
			capacity INT NOT NULL,
			enrolled_count INT NOT NULL,
			status VARCHAR(16) NOT NULL
		);
		INSERT INTO sections (section_id, course_code, title, schedule, room, instructor, capacity, enrolled_count, status)
		VALUES
			('SEC-101', 'INTE 301', 'Systems Integration and Architecture 1', 'SAT 08:00-11:00', 'LAB-301', 'Prof. R. Escober', 40, 10, 'OPEN'),
			('SEC-102', 'INTE 302', 'Enterprise Architecture Lab', 'SAT 13:00-16:00', 'LAB-302', 'Prof. R. Escober', 1, 1, 'FULL')
		ON CONFLICT (section_id) DO NOTHING;
	`)
	if err != nil {
		log.Fatalf("DB init error: %v", err)
	}
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "UP", "service": "course-section-service"})
}

func listSectionsHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	rows, err := db.Query("SELECT section_id, course_code, title, schedule, room, instructor, capacity, enrolled_count, status FROM sections ORDER BY section_id")
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	defer rows.Close()
	var list []Section
	for rows.Next() {
		var s Section
		rows.Scan(&s.SectionID, &s.CourseCode, &s.Title, &s.Schedule, &s.Room, &s.Instructor, &s.Capacity, &s.EnrolledCount, &s.Status)
		list = append(list, s)
	}
	json.NewEncoder(w).Encode(map[string]interface{}{"sections": list})
}

func availabilityCheckHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	var req struct {
		SectionIDs []string `json:"sectionIds"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(400)
		return
	}
	type Result struct {
		SectionID string `json:"sectionId"`
		Available bool   `json:"available"`
		Reason    string `json:"reason,omitempty"`
	}
	var results []Result
	for _, id := range req.SectionIDs {
		var capVal, enrolled int
		err := db.QueryRow("SELECT capacity, enrolled_count FROM sections WHERE section_id = $1", id).Scan(&capVal, &enrolled)
		if err != nil {
			results = append(results, Result{SectionID: id, Available: false, Reason: "SECTION_NOT_FOUND"})
		} else if enrolled >= capVal {
			results = append(results, Result{SectionID: id, Available: false, Reason: "SECTION_FULL"})
		} else {
			results = append(results, Result{SectionID: id, Available: true})
		}
	}
	json.NewEncoder(w).Encode(map[string]interface{}{"results": results})
}

// Atomic slot reservation preventing overbooking (ADD Section 10.2)
func reserveSectionsHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	var req struct {
		SectionIDs []string `json:"sectionIds"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(400)
		return
	}
	tx, err := db.Begin()
	if err != nil {
		w.WriteHeader(500)
		return
	}
	for _, id := range req.SectionIDs {
		res, err := tx.Exec("UPDATE sections SET enrolled_count = enrolled_count + 1 WHERE section_id = $1 AND enrolled_count < capacity", id)
		if err != nil {
			tx.Rollback()
			w.WriteHeader(500)
			return
		}
		affected, _ := res.RowsAffected()
		if affected == 0 {
			tx.Rollback()
			w.WriteHeader(409)
			json.NewEncoder(w).Encode(map[string]string{
				"error":     "SECTION_FULL",
				"sectionId": id,
				"message":   "Section has no remaining slots",
			})
			return
		}
	}
	tx.Commit()
	json.NewEncoder(w).Encode(map[string]interface{}{"reserved": true, "sectionIds": req.SectionIDs})
}

// Saga Compensating Action (ADD Section 9.2 H4 & Section 9.4 TC-04)
func releaseSectionsHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	var req struct {
		SectionIDs []string `json:"sectionIds"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(400)
		return
	}
	for _, id := range req.SectionIDs {
		db.Exec("UPDATE sections SET enrolled_count = GREATEST(enrolled_count - 1, 0) WHERE section_id = $1", id)
	}
	json.NewEncoder(w).Encode(map[string]interface{}{"released": true, "sectionIds": req.SectionIDs})
}

func main() {
	initDB()
	http.HandleFunc("/health", healthHandler)
	http.HandleFunc("/api/v1/sections", listSectionsHandler)
	http.HandleFunc("/api/v1/sections/availability-check", availabilityCheckHandler)
	http.HandleFunc("/api/v1/sections/reserve", reserveSectionsHandler)
	http.HandleFunc("/api/v1/sections/release", releaseSectionsHandler)
	log.Println("Course and Section Management Service listening on 3003")
	log.Fatal(http.ListenAndServe(":3003", nil))
}

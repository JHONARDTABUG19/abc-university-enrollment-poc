package main

import (
	"context"
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	_ "github.com/lib/pq"
	"github.com/segmentio/kafka-go"
)

// C4 Level 4 Entity: PaymentRecord (ADD Section 6.5 & 8.2)
type PaymentRecord struct {
	PaymentID       string  `json:"paymentId"`
	EnrollmentID    string  `json:"enrollmentId"`
	ReferenceNumber string  `json:"referenceNumber"`
	Amount          float64 `json:"amount"`
	PaymentDate     string  `json:"paymentDate"`
	PaymentStatus   string  `json:"paymentStatus"`
}

var db *sql.DB
var kafkaWriter *kafka.Writer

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
		CREATE TABLE IF NOT EXISTS payment_records (
			payment_id VARCHAR(32) PRIMARY KEY,
			enrollment_id VARCHAR(32) NOT NULL,
			reference_number VARCHAR(64) UNIQUE NOT NULL,
			amount NUMERIC(10,2) NOT NULL,
			payment_date VARCHAR(32) NOT NULL,
			payment_status VARCHAR(32) NOT NULL
		);
		INSERT INTO payment_records (payment_id, enrollment_id, reference_number, amount, payment_date, payment_status)
		VALUES
			('PAY-0001', 'ENR-DEMO01', 'REF-0001', 12500.00, '2026-11-14', 'VERIFIED'),
			('PAY-0002', 'ENR-DEMO02', 'REF-0002', 12500.00, '2026-11-15', 'FOR_REVIEW')
		ON CONFLICT (payment_id) DO NOTHING;
	`)
	if err != nil {
		log.Fatalf("Payment DB init error: %v", err)
	}
}

func publishPaymentEvent(p PaymentRecord) {
	if kafkaWriter == nil {
		return
	}
	msgBytes, _ := json.Marshal(map[string]interface{}{
		"eventId":    fmt.Sprintf("EVT-%d", time.Now().UnixNano()),
		"eventType":  "payment.status.updated",
		"occurredAt": time.Now().UTC().Format(time.RFC3339),
		"payload": map[string]interface{}{
			"paymentId":     p.PaymentID,
			"enrollmentId":  p.EnrollmentID,
			"paymentStatus": p.PaymentStatus,
			"updatedAt":     time.Now().UTC().Format(time.RFC3339),
		},
	})
	_ = kafkaWriter.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(p.PaymentID),
		Value: msgBytes,
	})
}

// PaymentProviderAdapter: Scheduled API polling (ADD Section 6.5 & 6.6)
func pollExternalProvider() int {
	providerURL := os.Getenv("PAYMENT_PROVIDER_URL")
	if providerURL == "" {
		providerURL = "http://toxiproxy:4003"
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(providerURL + "/payments?updatedSince=2026-01-01T00:00:00Z")
	if err != nil {
		log.Printf("Payment polling error: %v", err)
		return 0
	}
	defer resp.Body.Close()
	var data struct {
		Payments []PaymentRecord `json:"payments"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		return 0
	}
	updated := 0
	for _, p := range data.Payments {
		_, err := db.Exec(`
			INSERT INTO payment_records (payment_id, enrollment_id, reference_number, amount, payment_date, payment_status)
			VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (reference_number) DO UPDATE SET payment_status = EXCLUDED.payment_status`,
			p.PaymentID, p.EnrollmentID, p.ReferenceNumber, p.Amount, p.PaymentDate, p.PaymentStatus)
		if err == nil {
			updated++
			publishPaymentEvent(p)
		}
	}
	return updated
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "UP", "service": "payment-status-service"})
}

func paymentsHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	enrollmentID := r.URL.Query().Get("enrollmentId")
	statusFilter := r.URL.Query().Get("status")

	if enrollmentID != "" {
		var p PaymentRecord
		err := db.QueryRow("SELECT payment_id, enrollment_id, reference_number, amount, payment_date, payment_status FROM payment_records WHERE enrollment_id = $1", enrollmentID).
			Scan(&p.PaymentID, &p.EnrollmentID, &p.ReferenceNumber, &p.Amount, &p.PaymentDate, &p.PaymentStatus)
		if err != nil {
			// Return pending record if payment not yet posted
			json.NewEncoder(w).Encode(PaymentRecord{
				PaymentID:     "PAY-PENDING",
				EnrollmentID:  enrollmentID,
				PaymentStatus: "PENDING",
			})
			return
		}
		json.NewEncoder(w).Encode(p)
		return
	}

	query := "SELECT payment_id, enrollment_id, reference_number, amount, payment_date, payment_status FROM payment_records"
	var rows *sql.Rows
	var err error
	if statusFilter != "" {
		rows, err = db.Query(query+" WHERE payment_status = $1", statusFilter)
	} else {
		rows, err = db.Query(query)
	}
	if err != nil {
		w.WriteHeader(500)
		return
	}
	defer rows.Close()
	var list []PaymentRecord
	for rows.Next() {
		var p PaymentRecord
		rows.Scan(&p.PaymentID, &p.EnrollmentID, &p.ReferenceNumber, &p.Amount, &p.PaymentDate, &p.PaymentStatus)
		list = append(list, p)
	}
	json.NewEncoder(w).Encode(map[string]interface{}{"payments": list})
}

func reviewPaymentHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) < 4 {
		w.WriteHeader(400)
		return
	}
	paymentID := parts[3]
	var body struct {
		PaymentStatus string `json:"paymentStatus"`
		Remarks       string `json:"remarks"`
	}
	json.NewDecoder(r.Body).Decode(&body)
	_, err := db.Exec("UPDATE payment_records SET payment_status = $1 WHERE payment_id = $2", body.PaymentStatus, paymentID)
	if err != nil {
		w.WriteHeader(500)
		return
	}
	publishPaymentEvent(PaymentRecord{PaymentID: paymentID, PaymentStatus: body.PaymentStatus})
	json.NewEncoder(w).Encode(map[string]string{"paymentId": paymentID, "paymentStatus": body.PaymentStatus, "remarks": body.Remarks})
}

func triggerPollHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	count := pollExternalProvider()
	json.NewEncoder(w).Encode(map[string]interface{}{"polledRecords": count})
}

// AccountingReconciliationAdapter: SFTP/CSV-Excel Export & Import (ADD Section 6.6)
func exportReconciliationHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/csv")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=payments_export_%s.csv", time.Now().Format("20060102")))
	writer := csv.NewWriter(w)
	writer.Write([]string{"PaymentID", "EnrollmentID", "Amount", "PaymentDate", "PaymentStatus", "ReferenceNumber"})
	rows, _ := db.Query("SELECT payment_id, enrollment_id, amount, payment_date, payment_status, reference_number FROM payment_records")
	if rows != nil {
		defer rows.Close()
		for rows.Next() {
			var id, enr, dt, st, ref string
			var amt float64
			rows.Scan(&id, &enr, &amt, &dt, &st, &ref)
			writer.Write([]string{id, enr, fmt.Sprintf("%.2f", amt), dt, st, ref})
		}
	}
	writer.Flush()
}

func main() {
	initDB()
	broker := os.Getenv("KAFKA_BROKER")
	if broker == "" {
		broker = "redpanda:9092"
	}
	kafkaWriter = &kafka.Writer{
		Addr:     kafka.TCP(broker),
		Topic:    "payment.status.updated",
		Balancer: &kafka.LeastBytes{},
	}

	// Background Scheduled Polling Ticker (every 30s)
	go func() {
		for {
			time.Sleep(30 * time.Second)
			pollExternalProvider()
		}
	}()

	http.HandleFunc("/health", healthHandler)
	http.HandleFunc("/api/v1/payments", paymentsHandler)
	http.HandleFunc("/api/v1/payments/poll", triggerPollHandler)
	http.HandleFunc("/api/v1/payments/export", exportReconciliationHandler)
	http.HandleFunc("/api/v1/payments/", reviewPaymentHandler)

	log.Println("Payment Status Service listening on 3005")
	log.Fatal(http.ListenAndServe(":3005", nil))
}

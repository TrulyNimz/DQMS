package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	reset := flag.Bool("reset", false, "drop and re-seed all demo data")
	flag.Parse()

	dsn := os.Getenv("POSTGRES_URL")
	if dsn == "" {
		dsn = "postgres://dqms:dqms_secret@localhost:5432/dqms?sslmode=disable"
	}

	db, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		log.Fatalf("connecting to postgres: %v", err)
	}
	defer db.Close()

	ctx := context.Background()

	if *reset {
		log.Println("Resetting demo data...")
		db.Exec(ctx, `DELETE FROM counters`)
		db.Exec(ctx, `DELETE FROM queues`)
		db.Exec(ctx, `DELETE FROM branches`)
		db.Exec(ctx, `DELETE FROM tenants WHERE name IN ('Nairobi General Hospital', 'Jomo Kenyatta International Airport', 'Equity Bank Kenya')`)
	}

	tenants := []struct {
		name     string
		vertical string
		config   map[string]interface{}
	}{
		{
			name:     "Nairobi General Hospital",
			vertical: "HOSPITAL",
			config:   map[string]interface{}{"priorityRule": "hospital-triage-v1", "slaMinutes": 30},
		},
		{
			name:     "Jomo Kenyatta International Airport",
			vertical: "AIRPORT",
			config:   map[string]interface{}{"priorityRule": "airport-boarding-v1", "slaMinutes": 20},
		},
		{
			name:     "Equity Bank Kenya",
			vertical: "BANK",
			config:   map[string]interface{}{"priorityRule": "bank-segment-v1", "slaMinutes": 15},
		},
	}

	for _, t := range tenants {
		cfgJSON, _ := json.Marshal(t.config)
		var tenantID string
		err := db.QueryRow(ctx, `
			INSERT INTO tenants (name, vertical, config_json, is_active)
			VALUES ($1, $2, $3, true)
			ON CONFLICT DO NOTHING
			RETURNING id
		`, t.name, t.vertical, cfgJSON).Scan(&tenantID)
		if err != nil {
			log.Printf("tenant %q: %v (may already exist)", t.name, err)
			db.QueryRow(ctx, `SELECT id FROM tenants WHERE name = $1`, t.name).Scan(&tenantID)
		}
		if tenantID == "" {
			continue
		}

		// Create a default branch per tenant
		var branchID string
		err = db.QueryRow(ctx, `
			INSERT INTO branches (tenant_id, name, timezone, address, config_json, is_active)
			VALUES ($1, $2, 'Africa/Nairobi', 'Main Campus', '{}', true)
			ON CONFLICT DO NOTHING
			RETURNING id
		`, tenantID, fmt.Sprintf("%s - Main Branch", t.name)).Scan(&branchID)
		if err != nil || branchID == "" {
			db.QueryRow(ctx, `SELECT id FROM branches WHERE tenant_id = $1 LIMIT 1`, tenantID).Scan(&branchID)
		}

		log.Printf("Seeded tenant: %s (id=%s, branch=%s)", t.name, tenantID, branchID)

		// Seed demo agent user for this tenant
		email := fmt.Sprintf("agent@%s.demo", map[string]string{
			"HOSPITAL": "hospital",
			"AIRPORT":  "airport",
			"BANK":     "bank",
		}[t.vertical])
		_, err = db.Exec(ctx, `
			INSERT INTO users (tenant_id, email, password_hash, role, is_active)
			VALUES ($1, $2, $3, 'AGENT', true)
			ON CONFLICT (email) DO NOTHING
		`, tenantID, email,
			// bcrypt hash of "demo" (cost 10)
			"$2a$10$N9qo8uLOickgx2ZMRZoMyeIjZAgcfl7p92ldGxad68LJZdL17lhWy")
		if err != nil {
			log.Printf("demo user %s: %v", email, err)
		}

		// Seed demo admin user for this tenant
		adminEmail := fmt.Sprintf("admin@%s.demo", map[string]string{
			"HOSPITAL": "hospital",
			"AIRPORT":  "airport",
			"BANK":     "bank",
		}[t.vertical])
		_, err = db.Exec(ctx, `
			INSERT INTO users (tenant_id, email, password_hash, role, is_active)
			VALUES ($1, $2, $3, 'TENANT_ADMIN', true)
			ON CONFLICT (email) DO NOTHING
		`, tenantID, adminEmail,
			"$2a$10$N9qo8uLOickgx2ZMRZoMyeIjZAgcfl7p92ldGxad68LJZdL17lhWy")
		if err != nil {
			log.Printf("demo admin %s: %v", adminEmail, err)
		}
	}

	log.Println("Seed complete.")
}

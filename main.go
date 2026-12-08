package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/csv"
	"encoding/hex"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/starfederation/datastar-go/datastar"
)

type Category struct {
	ID   int
	Name string
}

type Product struct {
	ID           int
	SecretID     string
	Title        string
	PetType      string
	Price        float64
	StockQty     int
	CategoryID   int
	CategoryName string
}

type Hub struct {
	mu      sync.Mutex
	clients map[chan struct{}]struct{}
}

func newHub() *Hub {
	return &Hub{clients: make(map[chan struct{}]struct{})}
}

func (h *Hub) subscribe() chan struct{} {
	ch := make(chan struct{}, 1)
	h.mu.Lock()
	h.clients[ch] = struct{}{}
	h.mu.Unlock()
	return ch
}

func (h *Hub) unsubscribe(ch chan struct{}) {
	h.mu.Lock()
	delete(h.clients, ch)
	close(ch)
	h.mu.Unlock()
}

func (h *Hub) broadcast() {
	h.mu.Lock()
	for ch := range h.clients {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	h.mu.Unlock()
}

func genSecretID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func main() {
	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = ":8080"
	}
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://petuser:petpassword@localhost:5432/petshop?sslmode=disable"
	}

	db, err := sql.Open("pgx", dbURL)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for {
		if err := db.PingContext(ctx); err == nil {
			break
		}
		if ctx.Err() != nil {
			log.Fatalf("db ping failed: %v", ctx.Err())
		}
		time.Sleep(500 * time.Millisecond)
	}

	tmpl, err := template.ParseGlob("templates/*.html")
	if err != nil {
		log.Fatal(err)
	}

	hub := newHub()

	loadCategories := func(r *http.Request) ([]Category, error) {
		rows, err := db.QueryContext(r.Context(), `SELECT id, name FROM categories ORDER BY name`)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var list []Category
		for rows.Next() {
			var c Category
			if err := rows.Scan(&c.ID, &c.Name); err != nil {
				return nil, err
			}
			list = append(list, c)
		}
		return list, rows.Err()
	}

	loadProducts := func(r *http.Request, query, petType string, categoryID int) ([]Product, error) {
		var where []string
		var args []any
		idx := 1

		if q := strings.TrimSpace(query); q != "" {
			where = append(where, fmt.Sprintf("p.title ILIKE $%d", idx))
			args = append(args, "%"+q+"%")
			idx++
		}
		if pt := strings.TrimSpace(petType); pt != "" && pt != "all" {
			where = append(where, fmt.Sprintf("p.pet_type = $%d", idx))
			args = append(args, pt)
			idx++
		}
		if categoryID > 0 {
			where = append(where, fmt.Sprintf("p.category_id = $%d", idx))
			args = append(args, categoryID)
			idx++
		}

		sqlStr := `
			SELECT p.id, p.secret_id, p.title, p.pet_type, p.price, p.stock_qty, p.category_id, c.name
			FROM products p
			JOIN categories c ON c.id = p.category_id
		`
		if len(where) > 0 {
			sqlStr += " WHERE " + strings.Join(where, " AND ")
		}
		sqlStr += " ORDER BY p.id DESC"

		rows, err := db.QueryContext(r.Context(), sqlStr, args...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var items []Product
		for rows.Next() {
			var p Product
			if err := rows.Scan(&p.ID, &p.SecretID, &p.Title, &p.PetType, &p.Price, &p.StockQty, &p.CategoryID, &p.CategoryName); err != nil {
				return nil, err
			}
			items = append(items, p)
		}
		return items, rows.Err()
	}

	loadProductBySecret := func(r *http.Request, secretID string) (Product, bool, error) {
		var p Product
		err := db.QueryRowContext(r.Context(), `
			SELECT p.id, p.secret_id, p.title, p.pet_type, p.price, p.stock_qty, p.category_id, c.name
			FROM products p
			JOIN categories c ON c.id = p.category_id
			WHERE p.secret_id = $1
		`, secretID).Scan(&p.ID, &p.SecretID, &p.Title, &p.PetType, &p.Price, &p.StockQty, &p.CategoryID, &p.CategoryName)
		if err == sql.ErrNoRows {
			return p, false, nil
		}
		if err != nil {
			return p, false, err
		}
		return p, true, nil
	}

	renderTableHTML := func(r *http.Request, q, petType string, catID int) (string, error) {
		products, err := loadProducts(r, q, petType, catID)
		if err != nil {
			return "", err
		}
		var buf bytes.Buffer
		if err := tmpl.ExecuteTemplate(&buf, "products_table", products); err != nil {
			return "", err
		}
		return buf.String(), nil
	}

	mux := http.NewServeMux()

	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		cats, err := loadCategories(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		prods, err := loadProducts(r, "", "", 0)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		data := struct {
			ActivePage string
			Categories []Category
			Products   []Product
		}{
			ActivePage: "home",
			Categories: cats,
			Products:   prods,
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := tmpl.ExecuteTemplate(w, "home", data); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})

	mux.HandleFunc("GET /products/fragment", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("q")
		petType := r.URL.Query().Get("pet")
		catID, _ := strconv.Atoi(r.URL.Query().Get("cat"))

		htmlFrag, err := renderTableHTML(r, q, petType, catID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		sse := datastar.NewSSE(w, r)
		_ = sse.PatchElements(htmlFrag)
	})

	mux.HandleFunc("GET /add", func(w http.ResponseWriter, r *http.Request) {
		cats, err := loadCategories(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		data := struct {
			ActivePage string
			Categories []Category
		}{
			ActivePage: "add",
			Categories: cats,
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := tmpl.ExecuteTemplate(w, "add", data); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})

	mux.HandleFunc("POST /products", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, "bad form", http.StatusBadRequest)
			return
		}
		title := strings.TrimSpace(r.FormValue("title"))
		petType := strings.TrimSpace(r.FormValue("pet_type"))
		price, err := strconv.ParseFloat(strings.TrimSpace(r.FormValue("price")), 64)
		stockQty, errStock := strconv.Atoi(strings.TrimSpace(r.FormValue("stock_qty")))
		catID, errCat := strconv.Atoi(strings.TrimSpace(r.FormValue("category_id")))

		if title == "" || err != nil || errStock != nil || errCat != nil || price < 0 || stockQty < 0 || catID <= 0 {
			http.Error(w, "invalid fields", http.StatusBadRequest)
			return
		}

		secretID, err := genSecretID()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		_, err = db.ExecContext(r.Context(),
			`INSERT INTO products (secret_id, title, pet_type, price, stock_qty, category_id) VALUES ($1, $2, $3, $4, $5, $6)`,
			secretID, title, petType, price, stockQty, catID,
		)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		hub.broadcast()
		http.Redirect(w, r, "/", http.StatusSeeOther)
	})

	mux.HandleFunc("GET /edit/{secret_id}", func(w http.ResponseWriter, r *http.Request) {
		secretID := r.PathValue("secret_id")
		prod, ok, err := loadProductBySecret(r, secretID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if !ok {
			http.NotFound(w, r)
			return
		}
		cats, err := loadCategories(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		data := struct {
			ActivePage string
			Product    Product
			Categories []Category
		}{
			ActivePage: "home",
			Product:    prod,
			Categories: cats,
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := tmpl.ExecuteTemplate(w, "edit", data); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})

	mux.HandleFunc("POST /products/{secret_id}/update", func(w http.ResponseWriter, r *http.Request) {
		secretID := r.PathValue("secret_id")
		if err := r.ParseForm(); err != nil {
			http.Error(w, "bad form", http.StatusBadRequest)
			return
		}
		title := strings.TrimSpace(r.FormValue("title"))
		petType := strings.TrimSpace(r.FormValue("pet_type"))
		price, err := strconv.ParseFloat(strings.TrimSpace(r.FormValue("price")), 64)
		stockQty, errStock := strconv.Atoi(strings.TrimSpace(r.FormValue("stock_qty")))
		catID, errCat := strconv.Atoi(strings.TrimSpace(r.FormValue("category_id")))

		if secretID == "" || title == "" || err != nil || errStock != nil || errCat != nil || price < 0 || stockQty < 0 || catID <= 0 {
			http.Error(w, "invalid fields", http.StatusBadRequest)
			return
		}

		res, err := db.ExecContext(r.Context(),
			`UPDATE products SET title = $1, pet_type = $2, price = $3, stock_qty = $4, category_id = $5 WHERE secret_id = $6`,
			title, petType, price, stockQty, catID, secretID,
		)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if n, _ := res.RowsAffected(); n == 0 {
			http.NotFound(w, r)
			return
		}

		hub.broadcast()
		http.Redirect(w, r, "/", http.StatusSeeOther)
	})

	mux.HandleFunc("DELETE /products/{secret_id}", func(w http.ResponseWriter, r *http.Request) {
		secretID := r.PathValue("secret_id")
		if secretID == "" {
			http.Error(w, "missing secret_id", http.StatusBadRequest)
			return
		}
		res, err := db.ExecContext(r.Context(), `DELETE FROM products WHERE secret_id = $1`, secretID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if n, _ := res.RowsAffected(); n == 0 {
			http.NotFound(w, r)
			return
		}

		hub.broadcast()
		w.WriteHeader(http.StatusOK)
	})

	mux.HandleFunc("GET /events", func(w http.ResponseWriter, r *http.Request) {
		sse := datastar.NewSSE(w, r)
		ch := hub.subscribe()
		defer hub.unsubscribe(ch)

		for {
			select {
			case <-r.Context().Done():
				return
			case <-ch:
				q := r.URL.Query().Get("q")
				petType := r.URL.Query().Get("pet")
				catID, _ := strconv.Atoi(r.URL.Query().Get("cat"))

				htmlFrag, err := renderTableHTML(r, q, petType, catID)
				if err == nil {
					_ = sse.PatchElements(htmlFrag)
				}
			}
		}
	})

	mux.HandleFunc("GET /export", func(w http.ResponseWriter, r *http.Request) {
		prods, err := loadProducts(r, "", "", 0)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		data := struct {
			ActivePage string
			Count      int
		}{
			ActivePage: "export",
			Count:      len(prods),
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := tmpl.ExecuteTemplate(w, "export", data); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})

	mux.HandleFunc("GET /report.csv", func(w http.ResponseWriter, r *http.Request) {
		prods, err := loadProducts(r, "", "", 0)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="petshop_report.csv"`)
		_, _ = w.Write([]byte("\xEF\xBB\xBF"))

		cw := csv.NewWriter(w)
		cw.Comma = ';'
		_ = cw.Write([]string{"ID", "Товар", "Вид животного", "Категория", "Цена", "Остаток"})
		for _, p := range prods {
			_ = cw.Write([]string{
				strconv.Itoa(p.ID),
				p.Title,
				p.PetType,
				p.CategoryName,
				fmt.Sprintf("%.2f", p.Price),
				strconv.Itoa(p.StockQty),
			})
		}
		cw.Flush()
	})

	log.Printf("Listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}
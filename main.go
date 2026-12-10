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
	"path/filepath"
	"sort"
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

type PetOption struct {
	Code  string
	Label string
}

type Product struct {
	ID           int
	SecretID     string
	Title        string
	PetType      string
	PetLabel     string
	Price        float64
	StockQty     int
	CategoryID   int
	CategoryName string
	CreatedAt    time.Time
}

type Customer struct {
	ID        int
	SecretID  string
	FullName  string
	Phone     string
	Email     string
	CreatedAt time.Time
}

type OrderItem struct {
	ID           int
	OrderID      int
	ProductID    int
	ProductTitle string
	Quantity     int
	UnitPrice    float64
}

type Order struct {
	ID            int
	SecretID      string
	CustomerID    int
	CustomerName  string
	CustomerPhone string
	Status        string
	StatusLabel   string
	TotalAmount   float64
	CreatedAt     time.Time
	Items         []OrderItem
}

type Hub struct {
	mu      sync.RWMutex
	clients map[chan struct{}]struct{}
}

func newHub() *Hub {
	return &Hub{
		clients: make(map[chan struct{}]struct{}),
	}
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
	h.mu.RLock()
	defer h.mu.RUnlock()
	for ch := range h.clients {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

var petOptions = []PetOption{
	{Code: "cat", Label: "Кошки"},
	{Code: "dog", Label: "Собаки"},
	{Code: "bird", Label: "Птицы"},
	{Code: "rodent", Label: "Грызуны"},
	{Code: "fish", Label: "Рыбы"},
}

func petLabel(code string) string {
	for _, p := range petOptions {
		if p.Code == code {
			return p.Label
		}
	}
	return code
}

func isValidPetType(code string) bool {
	for _, p := range petOptions {
		if p.Code == code {
			return true
		}
	}
	return false
}

func orderStatusLabel(status string) string {
	switch status {
	case "new":
		return "Новый"
	case "paid":
		return "Оплачен"
	case "shipped":
		return "Отправлен"
	case "completed":
		return "Завершён"
	case "cancelled":
		return "Отменён"
	default:
		return status
	}
}

func genSecretID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func loadCategories(ctx context.Context, db *sql.DB) ([]Category, error) {
	rows, err := db.QueryContext(ctx, `SELECT id, name FROM categories ORDER BY name`)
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

func loadProducts(ctx context.Context, db *sql.DB, q, pet, cat string) ([]Product, error) {
	query := `
		SELECT
			p.id,
			p.secret_id,
			p.title,
			p.pet_type,
			p.price,
			p.stock_qty,
			p.category_id,
			c.name,
			p.created_at
		FROM products p
		JOIN categories c ON c.id = p.category_id
	`
	var conds []string
	var args []any
	idx := 1

	if q = strings.TrimSpace(q); q != "" {
		conds = append(conds, fmt.Sprintf("p.title ILIKE $%d", idx))
		args = append(args, "%"+q+"%")
		idx++
	}
	if pet = strings.TrimSpace(pet); pet != "" {
		conds = append(conds, fmt.Sprintf("p.pet_type = $%d", idx))
		args = append(args, pet)
		idx++
	}
	if cat = strings.TrimSpace(cat); cat != "" {
		if catID, err := strconv.Atoi(cat); err == nil && catID > 0 {
			conds = append(conds, fmt.Sprintf("p.category_id = $%d", idx))
			args = append(args, catID)
			idx++
		}
	}

	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += " ORDER BY p.id DESC"

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []Product
	for rows.Next() {
		var p Product
		if err := rows.Scan(
			&p.ID,
			&p.SecretID,
			&p.Title,
			&p.PetType,
			&p.Price,
			&p.StockQty,
			&p.CategoryID,
			&p.CategoryName,
			&p.CreatedAt,
		); err != nil {
			return nil, err
		}
		p.PetLabel = petLabel(p.PetType)
		list = append(list, p)
	}
	return list, rows.Err()
}

func loadProductBySecret(ctx context.Context, db *sql.DB, secretID string) (Product, error) {
	var p Product
	err := db.QueryRowContext(ctx, `
		SELECT
			p.id,
			p.secret_id,
			p.title,
			p.pet_type,
			p.price,
			p.stock_qty,
			p.category_id,
			c.name,
			p.created_at
		FROM products p
		JOIN categories c ON c.id = p.category_id
		WHERE p.secret_id = $1
	`, secretID).Scan(
		&p.ID,
		&p.SecretID,
		&p.Title,
		&p.PetType,
		&p.Price,
		&p.StockQty,
		&p.CategoryID,
		&p.CategoryName,
		&p.CreatedAt,
	)
	if err != nil {
		return Product{}, err
	}
	p.PetLabel = petLabel(p.PetType)
	return p, nil
}

func loadCustomers(ctx context.Context, db *sql.DB, q string) ([]Customer, error) {
	query := `
		SELECT id, secret_id, full_name, phone, COALESCE(email, ''), created_at
		FROM customers
	`
	var args []any
	if q = strings.TrimSpace(q); q != "" {
		query += ` WHERE full_name ILIKE $1 OR phone ILIKE $1 OR COALESCE(email, '') ILIKE $1`
		args = append(args, "%"+q+"%")
	}
	query += ` ORDER BY id DESC`

	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []Customer
	for rows.Next() {
		var c Customer
		if err := rows.Scan(&c.ID, &c.SecretID, &c.FullName, &c.Phone, &c.Email, &c.CreatedAt); err != nil {
			return nil, err
		}
		list = append(list, c)
	}
	return list, rows.Err()
}

func loadOrders(ctx context.Context, db *sql.DB) ([]Order, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT
			o.id,
			o.secret_id,
			o.customer_id,
			c.full_name,
			c.phone,
			o.status,
			o.total_amount,
			o.created_at
		FROM orders o
		JOIN customers c ON c.id = o.customer_id
		ORDER BY o.id DESC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var orders []Order
	orderIndex := make(map[int]int)
	for rows.Next() {
		var o Order
		if err := rows.Scan(
			&o.ID,
			&o.SecretID,
			&o.CustomerID,
			&o.CustomerName,
			&o.CustomerPhone,
			&o.Status,
			&o.TotalAmount,
			&o.CreatedAt,
		); err != nil {
			return nil, err
		}
		o.StatusLabel = orderStatusLabel(o.Status)
		orderIndex[o.ID] = len(orders)
		orders = append(orders, o)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(orders) == 0 {
		return orders, nil
	}

	itemRows, err := db.QueryContext(ctx, `
		SELECT
			oi.id,
			oi.order_id,
			oi.product_id,
			p.title,
			oi.quantity,
			oi.unit_price
		FROM order_items oi
		JOIN products p ON p.id = oi.product_id
		ORDER BY oi.id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer itemRows.Close()

	for itemRows.Next() {
		var it OrderItem
		if err := itemRows.Scan(
			&it.ID,
			&it.OrderID,
			&it.ProductID,
			&it.ProductTitle,
			&it.Quantity,
			&it.UnitPrice,
		); err != nil {
			return nil, err
		}
		if idx, ok := orderIndex[it.OrderID]; ok {
			orders[idx].Items = append(orders[idx].Items, it)
		}
	}
	return orders, itemRows.Err()
}

func createOrder(ctx context.Context, db *sql.DB, customerID int, items map[int]int) error {
	if customerID <= 0 || len(items) == 0 {
		return fmt.Errorf("выберите покупателя и хотя бы один товар")
	}

	productIDs := make([]int, 0, len(items))
	for pid, qty := range items {
		if pid <= 0 || qty <= 0 {
			return fmt.Errorf("некорректный товар или количество")
		}
		productIDs = append(productIDs, pid)
	}
	sort.Ints(productIDs)

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	type lockedProduct struct {
		id    int
		title string
		price float64
		qty   int
	}

	var locked []lockedProduct
	var totalAmount float64

	for _, pid := range productIDs {
		reqQty := items[pid]
		var lp lockedProduct
		lp.id = pid

		err := tx.QueryRowContext(ctx, `
			SELECT title, price, stock_qty
			FROM products
			WHERE id = $1
			FOR UPDATE
		`, pid).Scan(&lp.title, &lp.price, &lp.qty)
		if err == sql.ErrNoRows {
			return fmt.Errorf("товар #%d не найден", pid)
		}
		if err != nil {
			return err
		}

		if lp.qty < reqQty {
			return fmt.Errorf("недостаточно товара %q на складе (доступно: %d, запрошено: %d)", lp.title, lp.qty, reqQty)
		}

		if _, err := tx.ExecContext(ctx, `
			UPDATE products SET stock_qty = stock_qty - $1 WHERE id = $2
		`, reqQty, pid); err != nil {
			return err
		}

		lp.qty = reqQty
		locked = append(locked, lp)
		totalAmount += lp.price * float64(reqQty)
	}

	secretID, err := genSecretID()
	if err != nil {
		return err
	}

	var orderID int
	err = tx.QueryRowContext(ctx, `
		INSERT INTO orders (secret_id, customer_id, status, total_amount)
		VALUES ($1, $2, 'new', $3)
		RETURNING id
	`, secretID, customerID, totalAmount).Scan(&orderID)
	if err != nil {
		return err
	}

	for _, lp := range locked {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO order_items (order_id, product_id, quantity, unit_price)
			VALUES ($1, $2, $3, $4)
		`, orderID, lp.id, lp.qty, lp.price); err != nil {
			return err
		}
	}

	return tx.Commit()
}

func renderPage(w http.ResponseWriter, page string, data map[string]any) {
	funcMap := template.FuncMap{
		"eqInt": func(a, b int) bool { return a == b },
	}
	tmpl, err := template.New("layout.html").Funcs(funcMap).ParseFiles(
		filepath.Join("templates", "layout.html"),
		filepath.Join("templates", page),
	)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := tmpl.ExecuteTemplate(w, "layout", data); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func renderFragmentString(page, block string, data map[string]any) (string, error) {
	tmpl, err := template.ParseFiles(filepath.Join("templates", page))
	if err != nil {
		return "", err
	}
	var buf bytes.Buffer
	if err := tmpl.ExecuteTemplate(&buf, block, data); err != nil {
		return "", err
	}
	return buf.String(), nil
}

func renderFragment(w http.ResponseWriter, page, block string, data map[string]any) {
	htmlStr, err := renderFragmentString(page, block, data)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(htmlStr))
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

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	for {
		if err := db.PingContext(ctx); err == nil {
			break
		}
		if ctx.Err() != nil {
			log.Fatalf("не удалось подключиться к PostgreSQL: %v", err)
		}
		time.Sleep(500 * time.Millisecond)
	}

	hub := newHub()
	mux := http.NewServeMux()

	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("q")
		pet := r.URL.Query().Get("pet")
		cat := r.URL.Query().Get("cat")

		categories, err := loadCategories(r.Context(), db)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		products, err := loadProducts(r.Context(), db, q, pet, cat)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		renderPage(w, "home.html", map[string]any{
			"ActivePage": "home",
			"Categories": categories,
			"PetOptions": petOptions,
			"Products":   products,
			"Q":          q,
			"Pet":        pet,
			"Cat":        cat,
		})
	})

	mux.HandleFunc("GET /products/fragment", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("q")
		pet := r.URL.Query().Get("pet")
		cat := r.URL.Query().Get("cat")

		products, err := loadProducts(r.Context(), db, q, pet, cat)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		renderFragment(w, "home.html", "products_table", map[string]any{
			"Products": products,
		})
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
				pet := r.URL.Query().Get("pet")
				cat := r.URL.Query().Get("cat")
				scope := r.URL.Query().Get("scope")

				if scope == "customers" {
					customers, err := loadCustomers(r.Context(), db, q)
					if err != nil {
						return
					}
					frag, err := renderFragmentString("customers.html", "customers_table", map[string]any{
						"Customers": customers,
					})
					if err != nil {
						return
					}
					_ = sse.PatchElements(frag)
				} else {
					products, err := loadProducts(r.Context(), db, q, pet, cat)
					if err != nil {
						return
					}
					frag, err := renderFragmentString("home.html", "products_table", map[string]any{
						"Products": products,
					})
					if err != nil {
						return
					}
					_ = sse.PatchElements(frag)
				}
			}
		}
	})

	mux.HandleFunc("GET /add", func(w http.ResponseWriter, r *http.Request) {
		categories, err := loadCategories(r.Context(), db)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		renderPage(w, "add.html", map[string]any{
			"ActivePage": "add",
			"Categories": categories,
			"PetOptions": petOptions,
		})
	})

	mux.HandleFunc("POST /products", func(w http.ResponseWriter, r *http.Request) {
		title := strings.TrimSpace(r.FormValue("title"))
		petType := strings.TrimSpace(r.FormValue("pet_type"))
		price, errPrice := strconv.ParseFloat(strings.TrimSpace(r.FormValue("price")), 64)
		stockQty, errStock := strconv.Atoi(strings.TrimSpace(r.FormValue("stock_qty")))
		categoryID, errCat := strconv.Atoi(strings.TrimSpace(r.FormValue("category_id")))

		if title == "" || !isValidPetType(petType) || errPrice != nil || price < 0 || errStock != nil || stockQty < 0 || errCat != nil || categoryID <= 0 {
			http.Error(w, "Некорректные данные товара", http.StatusBadRequest)
			return
		}

		secretID, err := genSecretID()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		_, err = db.ExecContext(r.Context(), `
			INSERT INTO products (secret_id, title, pet_type, price, stock_qty, category_id)
			VALUES ($1, $2, $3, $4, $5, $6)
		`, secretID, title, petType, price, stockQty, categoryID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		hub.broadcast()
		http.Redirect(w, r, "/", http.StatusSeeOther)
	})

	mux.HandleFunc("GET /edit/{secret_id}", func(w http.ResponseWriter, r *http.Request) {
		secretID := r.PathValue("secret_id")
		product, err := loadProductBySecret(r.Context(), db, secretID)
		if err == sql.ErrNoRows {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		categories, err := loadCategories(r.Context(), db)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		renderPage(w, "edit.html", map[string]any{
			"ActivePage": "home",
			"Product":    product,
			"Categories": categories,
			"PetOptions": petOptions,
		})
	})

	mux.HandleFunc("POST /products/{secret_id}/update", func(w http.ResponseWriter, r *http.Request) {
		secretID := r.PathValue("secret_id")
		title := strings.TrimSpace(r.FormValue("title"))
		petType := strings.TrimSpace(r.FormValue("pet_type"))
		price, errPrice := strconv.ParseFloat(strings.TrimSpace(r.FormValue("price")), 64)
		stockQty, errStock := strconv.Atoi(strings.TrimSpace(r.FormValue("stock_qty")))
		categoryID, errCat := strconv.Atoi(strings.TrimSpace(r.FormValue("category_id")))

		if title == "" || !isValidPetType(petType) || errPrice != nil || price < 0 || errStock != nil || stockQty < 0 || errCat != nil || categoryID <= 0 {
			http.Error(w, "Некорректные данные товара", http.StatusBadRequest)
			return
		}

		res, err := db.ExecContext(r.Context(), `
			UPDATE products
			SET title = $1, pet_type = $2, price = $3, stock_qty = $4, category_id = $5
			WHERE secret_id = $6
		`, title, petType, price, stockQty, categoryID, secretID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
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
			http.NotFound(w, r)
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

	mux.HandleFunc("GET /customers", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("q")
		customers, err := loadCustomers(r.Context(), db, q)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		renderPage(w, "customers.html", map[string]any{
			"ActivePage": "customers",
			"Customers":  customers,
			"Q":          q,
		})
	})

	mux.HandleFunc("GET /customers/fragment", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("q")
		customers, err := loadCustomers(r.Context(), db, q)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		renderFragment(w, "customers.html", "customers_table", map[string]any{
			"Customers": customers,
		})
	})

	mux.HandleFunc("GET /customers/add", func(w http.ResponseWriter, r *http.Request) {
		renderPage(w, "customer_add.html", map[string]any{
			"ActivePage": "customers_add",
		})
	})

	mux.HandleFunc("POST /customers", func(w http.ResponseWriter, r *http.Request) {
		fullName := strings.TrimSpace(r.FormValue("full_name"))
		phone := strings.TrimSpace(r.FormValue("phone"))
		email := strings.TrimSpace(r.FormValue("email"))

		if fullName == "" || phone == "" {
			http.Error(w, "ФИО и телефон обязательны", http.StatusBadRequest)
			return
		}

		secretID, err := genSecretID()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		_, err = db.ExecContext(r.Context(), `
			INSERT INTO customers (secret_id, full_name, phone, email)
			VALUES ($1, $2, $3, NULLIF($4, ''))
		`, secretID, fullName, phone, email)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		hub.broadcast()
		http.Redirect(w, r, "/customers", http.StatusSeeOther)
	})

	mux.HandleFunc("DELETE /customers/{secret_id}", func(w http.ResponseWriter, r *http.Request) {
		secretID := r.PathValue("secret_id")
		if secretID == "" {
			http.NotFound(w, r)
			return
		}

		res, err := db.ExecContext(r.Context(), `DELETE FROM customers WHERE secret_id = $1`, secretID)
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

	mux.HandleFunc("GET /orders", func(w http.ResponseWriter, r *http.Request) {
		orders, err := loadOrders(r.Context(), db)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		renderPage(w, "orders.html", map[string]any{
			"ActivePage": "orders",
			"Orders":     orders,
		})
	})

	mux.HandleFunc("GET /orders/add", func(w http.ResponseWriter, r *http.Request) {
		customers, err := loadCustomers(r.Context(), db, "")
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		products, err := loadProducts(r.Context(), db, "", "", "")
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		renderPage(w, "order_add.html", map[string]any{
			"ActivePage": "orders_add",
			"Customers":  customers,
			"Products":   products,
		})
	})

	mux.HandleFunc("POST /orders", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, "Некорректная форма", http.StatusBadRequest)
			return
		}

		customerID, err := strconv.Atoi(strings.TrimSpace(r.FormValue("customer_id")))
		if err != nil || customerID <= 0 {
			http.Error(w, "Выберите покупателя", http.StatusBadRequest)
			return
		}

		rawProductIDs := r.Form["product_id"]
		rawQuantities := r.Form["quantity"]
		if len(rawProductIDs) == 0 || len(rawProductIDs) != len(rawQuantities) {
			http.Error(w, "Укажите товары и их количество", http.StatusBadRequest)
			return
		}

		items := make(map[int]int)
		for i := range rawProductIDs {
			pid, errP := strconv.Atoi(strings.TrimSpace(rawProductIDs[i]))
			qty, errQ := strconv.Atoi(strings.TrimSpace(rawQuantities[i]))
			if errP != nil || pid <= 0 || errQ != nil || qty <= 0 {
				http.Error(w, "Некорректные данные позиции заказа", http.StatusBadRequest)
				return
			}
			items[pid] += qty
		}

		if err := createOrder(r.Context(), db, customerID, items); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		hub.broadcast()
		http.Redirect(w, r, "/orders", http.StatusSeeOther)
	})

	mux.HandleFunc("GET /export", func(w http.ResponseWriter, r *http.Request) {
		products, err := loadProducts(r.Context(), db, "", "", "")
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		customers, err := loadCustomers(r.Context(), db, "")
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		renderPage(w, "export.html", map[string]any{
			"ActivePage":     "export",
			"ProductsCount":  len(products),
			"CustomersCount": len(customers),
		})
	})

	mux.HandleFunc("GET /report.csv", func(w http.ResponseWriter, r *http.Request) {
		products, err := loadProducts(r.Context(), db, "", "", "")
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
		for _, p := range products {
			_ = cw.Write([]string{
				strconv.Itoa(p.ID),
				p.Title,
				p.PetLabel,
				p.CategoryName,
				fmt.Sprintf("%.2f", p.Price),
				strconv.Itoa(p.StockQty),
			})
		}
		cw.Flush()
	})

	log.Printf("Listening on %s", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
}
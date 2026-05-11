package hub_test

import (
	"testing"

	"github.com/dqms/websocket-gateway/internal/hub"
	"github.com/google/uuid"
)

type mockConn struct {
	sent [][]byte
}

func (m *mockConn) Send(msg []byte) error {
	m.sent = append(m.sent, msg)
	return nil
}

func TestHub_BroadcastToBranch(t *testing.T) {
	h := hub.New()
	branchID := uuid.New()
	tenantID := uuid.New()

	conn1 := &mockConn{}
	conn2 := &mockConn{}
	connOther := &mockConn{}

	h.Register(uuid.New(), branchID, tenantID, uuid.Nil, hub.ClientTypeStaff, conn1)
	h.Register(uuid.New(), branchID, tenantID, uuid.Nil, hub.ClientTypeStaff, conn2)
	h.Register(uuid.New(), uuid.New(), tenantID, uuid.Nil, hub.ClientTypeStaff, connOther)

	msg := []byte(`{"type":"TOKEN_CALLED"}`)
	h.BroadcastToBranch(tenantID, branchID, msg)

	if len(conn1.sent) != 1 {
		t.Errorf("conn1: expected 1 message, got %d", len(conn1.sent))
	}
	if len(conn2.sent) != 1 {
		t.Errorf("conn2: expected 1 message, got %d", len(conn2.sent))
	}
	if len(connOther.sent) != 0 {
		t.Errorf("connOther: expected 0 messages, got %d", len(connOther.sent))
	}
}

func TestHub_BroadcastToToken(t *testing.T) {
	h := hub.New()
	tokenID := uuid.New()

	conn1 := &mockConn{}
	conn2 := &mockConn{}

	h.Register(uuid.New(), uuid.New(), uuid.New(), tokenID, hub.ClientTypeCustomer, conn1)
	h.Register(uuid.New(), uuid.New(), uuid.New(), uuid.New(), hub.ClientTypeCustomer, conn2)

	msg := []byte(`{"type":"TOKEN_CALLED"}`)
	h.BroadcastToToken(tokenID, msg)

	if len(conn1.sent) != 1 {
		t.Errorf("conn1: expected 1 message, got %d", len(conn1.sent))
	}
	if len(conn2.sent) != 0 {
		t.Errorf("conn2: expected 0 messages, got %d", len(conn2.sent))
	}
}

func TestHub_Unregister(t *testing.T) {
	h := hub.New()
	connID := uuid.New()
	branchID := uuid.New()
	tenantID := uuid.New()

	conn := &mockConn{}
	h.Register(connID, branchID, tenantID, uuid.Nil, hub.ClientTypeStaff, conn)
	h.Unregister(connID)

	h.BroadcastToBranch(tenantID, branchID, []byte("test"))
	if len(conn.sent) != 0 {
		t.Error("unregistered conn should not receive messages")
	}
}

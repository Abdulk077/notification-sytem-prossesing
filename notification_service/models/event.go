package models

type Event struct {
	EventID   string `json:"event_id"`
	EventType string `json:"event_type"`
	Version   string `json:"version"`
	Timestamp string `json:"timestamp"`
	PostID    string `json:"post_id"`
	LikedBy   string `json:"liked_by"`
	LikedTo   string `json:"liked_to"`
}
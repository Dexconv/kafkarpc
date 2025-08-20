package kafkarpc

import "github.com/IBM/sarama"

type consumerHandler struct{ srv *Server }

func (h *consumerHandler) Setup(sess sarama.ConsumerGroupSession) error {
	if h.srv.cfg.ForceLatest {
		for topic, parts := range sess.Claims() {
			for _, p := range parts {
				latest, err := h.srv.client.GetOffset(topic, p, sarama.OffsetNewest)
				if err != nil {
					h.srv.cfg.Logger.Warnf("get latest offset %s[%d]: %v", topic, p, err)
					continue
				}
				sess.MarkOffset(topic, p, latest, "")
				h.srv.cfg.Logger.Infof("[force-latest] starting %s[%d] at offset %d", topic, p, latest)
			}
		}
	}
	return nil
}

func (h *consumerHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (h *consumerHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		headers := hdrMap(msg.Headers)
		h.srv.cfg.Logger.Debugf("received topic=%s partition=%d offset=%d headers=%v", msg.Topic, msg.Partition, msg.Offset, headers)

		entry, ok := h.srv.reg.get(msg.Topic)
		if !ok {
			h.srv.cfg.Logger.Warnf("no handler for topic=%s; marking", msg.Topic)
			sess.MarkMessage(msg, "")
			continue
		}
		h.srv.enqueue(&task{msg: msg, headers: headers, entry: entry, session: sess})
	}
	return nil
}

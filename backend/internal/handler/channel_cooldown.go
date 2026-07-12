package handler

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/new-api-tools/backend/internal/models"
	"github.com/new-api-tools/backend/internal/service"
)

// RegisterChannelCooldownRoutes registers /api/channel-cooldown endpoints.
func RegisterChannelCooldownRoutes(r *gin.RouterGroup) {
	g := r.Group("/channel-cooldown")
	{
		g.GET("/status", GetChannelCooldownStatus)
		g.GET("/settings", GetChannelCooldownSettings)
		g.PUT("/settings", UpdateChannelCooldownSettings)
		g.GET("/rules", ListChannelCooldownRules)
		g.POST("/rules", CreateChannelCooldownRule)
		g.PUT("/rules/:id", UpdateChannelCooldownRule)
		g.DELETE("/rules/:id", DeleteChannelCooldownRule)
		g.GET("/channels", ListChannelCooldownChannels)
		g.GET("/state", ListChannelCooldownState)
		g.GET("/events", ListChannelCooldownEvents)
		g.POST("/scan", ScanChannelCooldown)
		g.POST("/log-source/confirm", ConfirmChannelCooldownLogSource)
		g.POST("/channels/:id/cooldown", ManualChannelCooldown)
		g.POST("/channels/:id/restore", ManualChannelCooldownRestore)
	}
}

func GetChannelCooldownStatus(c *gin.Context) {
	data, err := service.NewChannelCooldownService().Status(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, models.ErrorResp("CHANNEL_COOLDOWN_ERROR", err.Error(), ""))
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": data})
}

func GetChannelCooldownSettings(c *gin.Context) {
	data, err := service.NewChannelCooldownService().GetSettings(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, models.ErrorResp("CHANNEL_COOLDOWN_ERROR", err.Error(), ""))
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": data})
}

func UpdateChannelCooldownSettings(c *gin.Context) {
	var input service.ChannelCooldownSettingsInput
	if err := c.ShouldBindJSON(&input); err != nil {
		c.JSON(http.StatusBadRequest, models.ErrorResp("INVALID_PARAMS", "invalid JSON body", err.Error()))
		return
	}
	data, err := service.NewChannelCooldownService().UpdateSettings(c.Request.Context(), input)
	if err != nil {
		c.JSON(http.StatusBadRequest, models.ErrorResp("CHANNEL_COOLDOWN_SETTINGS_ERROR", err.Error(), ""))
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": data, "message": "已保存"})
}

func ListChannelCooldownRules(c *gin.Context) {
	var enabled *bool
	if raw := c.Query("enabled"); raw != "" {
		v := raw == "true" || raw == "1"
		enabled = &v
	}
	data, total, err := service.NewChannelCooldownService().ListRules(c.Request.Context(), parsePage(c), parsePageSize(c, 50, 200), enabled, c.Query("keyword"))
	if err != nil {
		c.JSON(http.StatusInternalServerError, models.ErrorResp("CHANNEL_COOLDOWN_ERROR", err.Error(), ""))
		return
	}
	c.JSON(http.StatusOK, models.NewPaginatedResponse(data, total, parsePage(c), parsePageSize(c, 50, 200)))
}

func CreateChannelCooldownRule(c *gin.Context) {
	var input service.ChannelCooldownRuleInput
	if err := c.ShouldBindJSON(&input); err != nil {
		c.JSON(http.StatusBadRequest, models.ErrorResp("INVALID_PARAMS", "invalid JSON body", err.Error()))
		return
	}
	data, err := service.NewChannelCooldownService().CreateRule(c.Request.Context(), input)
	if err != nil {
		c.JSON(http.StatusBadRequest, models.ErrorResp("CHANNEL_COOLDOWN_RULE_ERROR", err.Error(), ""))
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": data, "message": "规则已创建"})
}

func UpdateChannelCooldownRule(c *gin.Context) {
	id, ok := channelCooldownIDParam(c, "id")
	if !ok {
		return
	}
	var input service.ChannelCooldownRuleInput
	if err := c.ShouldBindJSON(&input); err != nil {
		c.JSON(http.StatusBadRequest, models.ErrorResp("INVALID_PARAMS", "invalid JSON body", err.Error()))
		return
	}
	data, err := service.NewChannelCooldownService().UpdateRule(c.Request.Context(), id, input)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, service.ErrChannelCooldownNotFound) {
			status = http.StatusNotFound
		}
		c.JSON(status, models.ErrorResp("CHANNEL_COOLDOWN_RULE_ERROR", err.Error(), ""))
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": data, "message": "规则已更新"})
}

func DeleteChannelCooldownRule(c *gin.Context) {
	id, ok := channelCooldownIDParam(c, "id")
	if !ok {
		return
	}
	err := service.NewChannelCooldownService().DeleteRule(c.Request.Context(), id)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, service.ErrChannelCooldownNotFound) {
			status = http.StatusNotFound
		}
		c.JSON(status, models.ErrorResp("CHANNEL_COOLDOWN_RULE_ERROR", err.Error(), ""))
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "message": "规则已删除"})
}

func ListChannelCooldownChannels(c *gin.Context) {
	data, err := service.NewChannelCooldownService().ListChannels(c.Request.Context(), c.Query("keyword"), parseLimit(c, 200, 1000))
	if err != nil {
		c.JSON(http.StatusInternalServerError, models.ErrorResp("CHANNEL_COOLDOWN_ERROR", err.Error(), ""))
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": data})
}

func ListChannelCooldownState(c *gin.Context) {
	data, total, err := service.NewChannelCooldownService().ListStates(c.Request.Context(), c.Query("status"), parsePage(c), parsePageSize(c, 50, 200))
	if err != nil {
		c.JSON(http.StatusInternalServerError, models.ErrorResp("CHANNEL_COOLDOWN_ERROR", err.Error(), ""))
		return
	}
	c.JSON(http.StatusOK, models.NewPaginatedResponse(data, total, parsePage(c), parsePageSize(c, 50, 200)))
}

func ListChannelCooldownEvents(c *gin.Context) {
	channelID, _ := strconv.ParseInt(c.Query("channel_id"), 10, 64)
	data, total, err := service.NewChannelCooldownService().ListEvents(c.Request.Context(), channelID, c.Query("event_type"), parsePage(c), parsePageSize(c, 50, 200))
	if err != nil {
		c.JSON(http.StatusInternalServerError, models.ErrorResp("CHANNEL_COOLDOWN_ERROR", err.Error(), ""))
		return
	}
	c.JSON(http.StatusOK, models.NewPaginatedResponse(data, total, parsePage(c), parsePageSize(c, 50, 200)))
}

func ScanChannelCooldown(c *gin.Context) {
	data, err := service.NewChannelCooldownService().ScanOnce(c.Request.Context())
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, service.ErrChannelCooldownBusy) || errors.Is(err, service.ErrChannelCooldownConflict) {
			status = http.StatusConflict
		} else if errors.Is(err, service.ErrChannelCooldownLogSourceUnavailable) {
			status = http.StatusServiceUnavailable
		}
		c.JSON(status, models.ErrorResp("CHANNEL_COOLDOWN_SCAN_ERROR", err.Error(), ""))
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": data})
}

func ConfirmChannelCooldownLogSource(c *gin.Context) {
	data, err := service.NewChannelCooldownService().ConfirmLegacyLogSource(c.Request.Context())
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, service.ErrChannelCooldownBusy) || errors.Is(err, service.ErrChannelCooldownConflict) {
			status = http.StatusConflict
		} else if errors.Is(err, service.ErrChannelCooldownLogSourceUnavailable) {
			status = http.StatusServiceUnavailable
		}
		c.JSON(status, models.ErrorResp("CHANNEL_COOLDOWN_LOG_SOURCE_CONFIRM_ERROR", err.Error(), ""))
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"data":    data,
		"message": "日志源身份已确认并绑定，未扫描日志",
	})
}

func ManualChannelCooldown(c *gin.Context) {
	id, ok := channelCooldownIDParam(c, "id")
	if !ok {
		return
	}
	var input service.ChannelCooldownManualCooldownInput
	if err := c.ShouldBindJSON(&input); err != nil {
		c.JSON(http.StatusBadRequest, models.ErrorResp("INVALID_PARAMS", "invalid JSON body", err.Error()))
		return
	}
	data, err := service.NewChannelCooldownService().ManualCooldown(c.Request.Context(), id, input)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, service.ErrChannelCooldownBusy) || errors.Is(err, service.ErrChannelCooldownConflict) {
			status = http.StatusConflict
		}
		c.JSON(status, models.ErrorResp("CHANNEL_COOLDOWN_MANUAL_ERROR", err.Error(), ""))
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": data, "message": "渠道已进入冷却"})
}

func ManualChannelCooldownRestore(c *gin.Context) {
	id, ok := channelCooldownIDParam(c, "id")
	if !ok {
		return
	}
	var input service.ChannelCooldownManualRestoreInput
	if err := c.ShouldBindJSON(&input); err != nil {
		c.JSON(http.StatusBadRequest, models.ErrorResp("INVALID_PARAMS", "invalid JSON body", err.Error()))
		return
	}
	data, err := service.NewChannelCooldownService().ManualRestore(c.Request.Context(), id, input)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, service.ErrChannelCooldownBusy) || errors.Is(err, service.ErrChannelCooldownConflict) {
			status = http.StatusConflict
		}
		c.JSON(status, models.ErrorResp("CHANNEL_COOLDOWN_RESTORE_ERROR", err.Error(), ""))
		return
	}
	message := "渠道已恢复"
	if data.RestoreStatus == "skipped" {
		message = "渠道冷却记录已确认并关闭，未修改 NewAPI"
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": data, "message": message})
}

func channelCooldownIDParam(c *gin.Context, name string) (int64, bool) {
	id, err := strconv.ParseInt(c.Param(name), 10, 64)
	if err != nil || id <= 0 {
		c.JSON(http.StatusBadRequest, models.ErrorResp("INVALID_PARAMS", "invalid id", ""))
		return 0, false
	}
	return id, true
}

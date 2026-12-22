package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/chaugiakhang193/go-mini-feed/internal/config"
)

func TestEachChoiceOfBoardsHasItsOwnQueue(t *testing.T) {
	app, err := config.LoadApp("../../configs/config.yaml")
	require.NoError(t, err)

	all, err := tradeQueue(app, "")
	require.NoError(t, err)
	main, err := tradeQueue(app, "main")
	require.NoError(t, err)
	_, err = tradeQueue(app, "MAIN")

	assert.Equal(t, "#", all.BindingKey)
	assert.Equal(t, "main", main.BindingKey)
	assert.NotEqual(t, all.Name, main.Name)
	assert.Equal(t, app.RabbitMQ.Exchanges.Matched, main.Exchange)
	assert.ErrorContains(t, err, `want one of ["main" "odd" "pt"]`)
}

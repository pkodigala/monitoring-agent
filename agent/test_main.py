import pytest
from main import check_threshold, run_check, CheckConfig


# 1. Unit Test for a pure function: check_threshold
@pytest.mark.parametrize("value, operator, threshold, expected", [
    (90, '>', 80, True),   # Should trigger
    (70, '>', 80, False),  # Should not trigger
    (50, '<', 60, True),   # Should trigger
    (70, '<', 60, False),  # Should not trigger
    (80, '>=', 80, True),  # Should trigger
    (80, '==', 80, True),  # Should trigger
])
def test_check_threshold(value, operator, threshold, expected):
    """Tests the threshold evaluation logic with various operators."""
    assert check_threshold(value, threshold, operator) == expected


# 2. Integration-style test for a complex function: run_check
def test_run_check_sends_metric_and_alert(mocker):
    """
    Tests that run_check:
    1. Executes the command.
    2. Sends a QoS metric.
    3. Sends an alert when the threshold is breached.
    """
    # --- Arrange ---
    # Mock the external dependencies
    mock_subprocess_run = mocker.patch('main.subprocess.run')
    mock_producer = mocker.MagicMock()
    mock_producer.send = mocker.MagicMock()

    # Configure the mock command to return a value that will trigger an alert
    mock_subprocess_run.return_value.stdout = "95.5" # High value

    # Define the check configuration for this test
    test_config = CheckConfig(
        name="test_cpu",
        command="dummy command",
        interval=60,
        threshold=90.0,
        operator='>',
        severity='CRITICAL'
    )

    # --- Act ---
    run_check(test_config, mock_producer)

    # --- Assert ---
    # Check that the producer's 'send' method was called twice: once for metric, once for alert
    assert mock_producer.send.call_count == 2
    mock_producer.flush.assert_called_once()
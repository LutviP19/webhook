<?php 

declare(strict_types=1);

/**
 * dump the data and kill the page.
 *
 * @param array $data
 * @return string
 */
function dd($data = [], $json = false)
{
    // Debug output JSON
    if ($json) {
        die(json_encode($data, JSON_UNESCAPED_SLASHES | JSON_PRETTY_PRINT));
    }

    // Debug output TEXT/HTML
    echo "<pre>", var_dump($data), "</pre>";
    die();
}

if (!function_exists('normalize_path')) {
    /**
     * Normalized paths to be compatible with Docker, Linux, and Windows
     *
     * @param string $path The raw path to repair
     * @return string Path that has been normalized according to the OS
     */
    function normalize_path(string $path): string
    {
        // 1. Ubah semua backslash (\) dan forward slash (/) menjadi separator bawaan OS saat ini
        $normalized = str_replace(['/', '\\'], DIRECTORY_SEPARATOR, $path);

        // 2. Bersihkan separator ganda yang tidak sengaja terbentuk (misal: /// atau \\)
        $double_separator = DIRECTORY_SEPARATOR . DIRECTORY_SEPARATOR;
        while (strpos($normalized, $double_separator) !== false) {
            $normalized = str_replace($double_separator, DIRECTORY_SEPARATOR, $normalized);
        }

        return $normalized;
    }
}

/**
 * Simple log system with category levels.
 */
if (!function_exists("write_log")) {
    function write_log(mixed $message, ?string $moduleName = "", ?string $level = "info", ?string $file = null)
    {
        // Specify the log folder path
        $logDir = normalize_path(APPPATH . "webhook-test/tmp/logs/");

        $fileName = $file ?? "app_" . str_replace(" ", "_", $level) . ".log";
        $logFile = $logDir . $fileName;

        if (!is_dir($logDir)) {
            mkdir($logDir, 0755, true);
        }

        if (!file_exists($logFile)) {
            touch($logFile);
            chmod($logFile, 0666);
        }

        $timestamp = date("Y-m-d H:i:s");
        $levelUpper = strtoupper((string) $level);
        $datatype = gettype($message);

        if (is_array($message) || is_object($message)) {
            $message = json_encode($message, JSON_UNESCAPED_SLASHES);
        }

        $formattedMessage = sprintf(
            "[%s][%s][%s](%s): %s" . PHP_EOL,
            date("Y-m-d H:i:s"),
            $levelUpper,
            $moduleName,
            $datatype,
            $message,
        );

        file_put_contents($logFile, $formattedMessage, FILE_APPEND | LOCK_EX);
    }
}

/**
 *Loading variables from .env file into PHP environment
 */
if (!function_exists("load_env")) {
    function load_env($path = null)
    {
        if ($path === null) {
            $path = APPPATH . ".env";
        }

        if (!file_exists($path)) {
            return false;
        }

        $lines = file($path, FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES);
        foreach ($lines as $line) {
            // Ignore lines starting with comment #
            if (str_starts_with(trim($line), "#")) {
                continue;
            }

            // Split based on equal sign (=)
            [$name, $value] = explode("=", $line, 2);
            $name = trim($name);
            $value = trim($value);
            
            $value = trim($value, '"\'');

            $value = trim($value, " \t\n\r\0\x0B\"'");
            preg_match_all('/\${([^}]+)}/', $value, $matches);

            if (!empty($matches[1])) {
                foreach ($matches[1] as $embeddedVar) {
                    $replacement = $_ENV[$embeddedVar] ?? (getenv($embeddedVar) ?? "");
                    $value = str_replace('${' . $embeddedVar . "}", $replacement, $value);
                }
            }
            // ----------------------------------

            // Insert it into the PHP environment
            if (!array_key_exists($name, $_SERVER) && !array_key_exists($name, $_ENV)) {
                putenv(sprintf("%s=%s", $name, $value));
                $_ENV[$name] = $value;
                $_SERVER[$name] = $value;
            }
        }
        return true;
    }
}

/**
 *Convert selected environment variables to JSON format for Frontend.
 */
if (!function_exists("env_to_json")) {
    function env_to_json(array $keys)
    {
        $output = [];
        foreach ($keys as $key) {
            $output[$key] = env($key);
        }
        return json_encode($output);
    }
}

/**
 *Retrieves values ​​from the environment with default value support
 */
if (!function_exists("env")) {
    function env($key, $default = null)
    {
        $value = getenv($key);
        if ($value === false) {
            return $default;
        }
        // Convert the string data type to boolean if necessary
        return match (strtolower($value)) {
            "true" => true,
            "false" => false,
            "null" => null,
            default => $value,
        };
    }
}
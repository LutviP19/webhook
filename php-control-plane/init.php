<?php 

declare(strict_types=1);

if (!defined('APPPATH')) {
    define('APPPATH', __DIR__ . DIRECTORY_SEPARATOR);
}

require_once "vendor/autoload.php";

// Load the .env file
load_env();

// Use Throwable to catch Errors.
set_exception_handler(function (\Throwable $exception) {
    $message = $exception->getMessage();
    $file = $exception->getFile();
    $line = $exception->getLine();
    $trace = $exception->getTraceAsString(); // This is to retrieve the stack trace

    $logEntry = "Message: $message\n";
    $logEntry .= "Location: $file on line $line\n";
    // $logEntry .= "Stack Trace:\n$trace\n";
    $logEntry .= str_repeat("-", 50); // Separation line between logs
    if(config('app.debug')) {
        write_log($logEntry, "App.Core", "error", "app-error.log");
    }

    // JSON Output
    $status = 500;
    $message = "An internal error occurred. Please try again later.";
    json_decode(["status" => $status, "message" => $message]);
    exit();
});